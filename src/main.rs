use std::io::{self, Write};
use std::process::Command;
use std::sync::Arc;
use anyhow::{Result, anyhow};
use rusqlite::{Connection, params};
use tokio::sync::Mutex;
use std::collections::HashMap;

const DB_FILE: &str = "ssh_tunnels.sqlite";

#[derive(Debug, Clone)]
struct Server {
    id: i32,
    alias: String,
    user_at_host: String,
}

#[derive(Debug, Clone)]
struct Tunnel {
    id: i32,
    server_id: i32,
    server_alias: String,
    tunnel_spec: String,
    status: String,
}

// --- Database Functions ---

fn setup_db() -> Result<Connection> {
    let conn = Connection::open(DB_FILE)?;
    conn.execute_batch(
        "BEGIN;
         CREATE TABLE IF NOT EXISTS servers (
             id INTEGER PRIMARY KEY,
             alias TEXT NOT NULL UNIQUE,
             user_at_host TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS tunnels (
             id INTEGER PRIMARY KEY,
             server_id INTEGER NOT NULL,
             tunnel_spec TEXT NOT NULL,
             status TEXT NOT NULL DEFAULT 'closed',
             FOREIGN KEY(server_id) REFERENCES servers(id) ON DELETE CASCADE
         );
         COMMIT;",
    )?;
    Ok(conn)
}

fn load_servers(conn: &Connection) -> Result<Vec<Server>> {
    let mut stmt = conn.prepare("SELECT id, alias, user_at_host FROM servers ORDER BY alias")?;
    let server_iter = stmt.query_map(params![], |row| {
        Ok(Server {
            id: row.get(0)?,
            alias: row.get(1)?,
            user_at_host: row.get(2)?,
        })
    })?;

    server_iter.collect::<Result<Vec<_>, _>>()
        .map_err(|e| anyhow!("Failed to load servers: {}", e))
}

fn save_server(conn: &Connection, alias: &str, user_at_host: &str) -> Result<Server> {
    conn.execute(
        "INSERT INTO servers (alias, user_at_host) VALUES (?1, ?2)",
        params![alias, user_at_host],
    )?;
    let id = conn.last_insert_rowid() as i32;
    Ok(Server {
        id,
        alias: alias.to_string(),
        user_at_host: user_at_host.to_string(),
    })
}

fn save_tunnel(conn: &Connection, server_id: i32, tunnel_spec: &str) -> Result<i32> {
    conn.execute(
        "INSERT INTO tunnels (server_id, tunnel_spec, status) VALUES (?1, ?2, 'closed')",
        params![server_id, tunnel_spec],
    )?;
    Ok(conn.last_insert_rowid() as i32)
}

fn update_tunnel_status(conn: &Connection, tunnel_id: i32, status: &str) -> Result<()> {
    conn.execute(
        "UPDATE tunnels SET status = ?2 WHERE id = ?1",
        params![tunnel_id, status],
    )?;
    Ok(())
}

fn delete_tunnel(conn: &Connection, tunnel_id: i32) -> Result<()> {
    conn.execute("DELETE FROM tunnels WHERE id = ?1", params![tunnel_id])?;
    Ok(())
}

fn load_persisted_tunnels(conn: &Connection) -> Result<Vec<Tunnel>> {
    let mut stmt = conn.prepare(
        "SELECT t.id, t.server_id, s.alias, t.tunnel_spec, t.status
         FROM tunnels t
         JOIN servers s ON t.server_id = s.id
         ORDER BY t.status DESC, s.alias",
    )?;

    let tunnel_iter = stmt.query_map(params![], |row| {
        Ok(Tunnel {
            id: row.get(0)?,
            server_id: row.get(1)?,
            server_alias: row.get(2)?,
            tunnel_spec: row.get(3)?,
            status: row.get(4)?,
        })
    })?;

    tunnel_iter.collect::<Result<Vec<_>, _>>()
        .map_err(|e| anyhow!("Failed to load tunnels: {}", e))
}

fn get_server_by_id(conn: &Connection, server_id: i32) -> Result<Server> {
    conn.query_row(
        "SELECT id, alias, user_at_host FROM servers WHERE id = ?1",
        params![server_id],
        |row| {
            Ok(Server {
                id: row.get(0)?,
                alias: row.get(1)?,
                user_at_host: row.get(2)?,
            })
        }
    ).map_err(|e| anyhow!("Server not found: {}", e))
}

// --- Console I/O Functions ---

fn prompt(message: &str) -> Result<String> {
    print!("{}", message);
    io::stdout().flush()?;
    let mut input = String::new();
    io::stdin().read_line(&mut input)?;
    Ok(input.trim().to_string())
}

fn prompt_new_server(conn: &Connection) -> Result<Server> {
    println!("\n--- Add New Server ---");
    let alias = prompt("Enter server alias (e.g., 'prod-db-jump'): ")?;
    let user_at_host = prompt("Enter SSH connection string (user@host or user@host:port): ")?;

    if alias.is_empty() || user_at_host.is_empty() {
        return Err(anyhow!("Alias and host cannot be empty."));
    }

    match save_server(conn, &alias, &user_at_host) {
        Ok(server) => {
            println!("✅ Server '{}' added.", server.alias);
            Ok(server)
        }
        Err(e) => Err(anyhow!("Failed to save server: {}", e))
    }
}

fn select_server(conn: &Connection) -> Result<Server> {
    let servers = load_servers(conn)?;

    if servers.is_empty() {
        println!("\nNo servers found. Let's add one.");
        return prompt_new_server(conn);
    }

    println!("\n=== Select a Server ===");
    for (i, srv) in servers.iter().enumerate() {
        println!("[{}] {} ({})", i + 1, srv.alias, srv.user_at_host);
    }
    println!("[N] New server");

    let choice = prompt("> ")?.to_uppercase();

    if choice == "N" {
        return prompt_new_server(conn);
    }

    match choice.parse::<usize>() {
        Ok(idx) if idx > 0 && idx <= servers.len() => Ok(servers[idx - 1].clone()),
        _ => Err(anyhow!("Invalid selection.")),
    }
}

// --- SSH Tunnel Building Functions ---

fn build_local() -> Result<String> {
    let local_port = prompt("Local port (e.g., 8080): ")?;
    if local_port.is_empty() {
        return Err(anyhow!("Local port is required."));
    }

    let remote_host = prompt("Remote host (default: localhost): ")?;
    let remote_host = if remote_host.is_empty() { "localhost" } else { &remote_host };

    let remote_port = prompt(&format!("Remote port (default: {}): ", local_port))?;
    let remote_port = if remote_port.is_empty() { &local_port } else { &remote_port };

    Ok(format!("-L {}:{}:{}", local_port, remote_host, remote_port))
}

fn build_remote() -> Result<String> {
    let remote_port = prompt("Remote port (e.g., 8080): ")?;
    if remote_port.is_empty() {
        return Err(anyhow!("Remote port is required."));
    }

    let local_host = prompt("Local host (default: localhost): ")?;
    let local_host = if local_host.is_empty() { "localhost" } else { &local_host };

    let local_port = prompt(&format!("Local port (default: {}): ", remote_port))?;
    let local_port = if local_port.is_empty() { &remote_port } else { &local_port };

    Ok(format!("-R {}:{}:{}", remote_port, local_host, local_port))
}

fn build_dynamic() -> Result<String> {
    let local_socks_port = prompt("Local SOCKS port (e.g., 1080): ")?;

    if local_socks_port.is_empty() {
        return Err(anyhow!("Local SOCKS port is required."));
    }

    Ok(format!("-D {}", local_socks_port))
}

async fn launch_ssh_tunnel(
    conn: &Connection,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
    tunnel: Tunnel,
) -> Result<()> {
    let server = get_server_by_id(conn, tunnel.server_id)?;

    let parts: Vec<&str> = tunnel.tunnel_spec.splitn(2, ' ').collect();
    if parts.len() != 2 {
        return Err(anyhow!("Invalid tunnel spec format: {}", tunnel.tunnel_spec));
    }
    let (flag, spec) = (parts[0], parts[1]);

    let mut cmd = Command::new("ssh");
    cmd.arg("-N")
        .arg(flag)
        .arg(spec)
        .arg(&server.user_at_host);

    println!("\n🚀 Launching tunnel:");
    println!("-> ssh -N {} {} {}", flag, spec, server.user_at_host);

    let child = tokio::process::Command::from(cmd)
        .spawn()
        .map_err(|e| anyhow!("Failed to spawn SSH process: {}", e))?;

    let pid = child.id().ok_or_else(|| anyhow!("Failed to get process ID"))?;

    // Update tunnel status in DB
    update_tunnel_status(conn, tunnel.id, "open")?;

    println!("✅ Tunnel launched! Process ID: {}", pid);
    println!("Tunnel ID: {}", tunnel.id);

    // Store the child process
    tunnels.lock().await.insert(tunnel.id, child);

    Ok(())
}

async fn create_tunnel(
    conn: &Connection,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
) -> Result<()> {
    // Select/Add Server
    let server = select_server(conn)?;

    // Select Tunnel Type
    println!("\n--- Select Tunnel Type ---");
    println!("[1] Local Forwarding (-L)");
    println!("[2] Remote Forwarding (-R)");
    println!("[3] Dynamic SOCKS (-D)");

    let choice = prompt("> ")?;

    let tunnel_spec = match choice.as_str() {
        "1" => build_local()?,
        "2" => build_remote()?,
        "3" => build_dynamic()?,
        _ => return Err(anyhow!("Invalid choice.")),
    };

    // Save tunnel in DB
    let tunnel_id = save_tunnel(conn, server.id, &tunnel_spec)?;

    let tunnel = Tunnel {
        id: tunnel_id,
        server_id: server.id,
        server_alias: server.alias,
        tunnel_spec,
        status: "closed".to_string(),
    };

    // Launch the tunnel
    launch_ssh_tunnel(conn, tunnels, tunnel).await
}

async fn list_tunnels(conn: &Connection, tunnels: &Mutex<HashMap<i32, tokio::process::Child>>) -> Result<()> {
    let db_tunnels = load_persisted_tunnels(conn)?;
    let active_map = tunnels.lock().await;

    if db_tunnels.is_empty() {
        println!("\n📋 No saved tunnels.");
        return Ok(());
    }

    println!("\n📋 Saved Tunnels:");
    println!("{:-<110}", "");
    println!("{:<4} | {:<20} | {:<50} | {:<12} | {:<10}",
        "ID", "Server Alias", "Tunnel Spec", "DB Status", "Process");
    println!("{:-<110}", "");

    for tunnel in db_tunnels.iter() {
        let is_active = active_map.contains_key(&tunnel.id);
        let process_status = if is_active { "Running" } else { "-" };

        println!("{:<4} | {:<20} | {:<50} | {:<12} | {:<10}",
            tunnel.id,
            tunnel.server_alias,
            tunnel.tunnel_spec,
            tunnel.status,
            process_status
        );
    }
    println!("{:-<110}", "");
    Ok(())
}

async fn kill_tunnel(
    conn: &Connection,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
) -> Result<()> {
    list_tunnels(conn, &tunnels).await?;

    let input = prompt("\nEnter Tunnel ID to close (or 'D' to delete permanently, 'C' to cancel): ")?.to_uppercase();

    if input == "C" {
        return Ok(());
    }

    if input == "D" {
        return delete_tunnel_menu(conn, &tunnels).await;
    }

    let tunnel_id: i32 = input.parse()
        .map_err(|_| anyhow!("Invalid tunnel ID"))?;

    let mut tunnels_map = tunnels.lock().await;

    if let Some(mut child) = tunnels_map.remove(&tunnel_id) {
        let pid = child.id().unwrap_or(0);
        if let Err(e) = child.kill().await {
            eprintln!("⚠️  Warning: Could not kill SSH process (PID: {}): {}", pid, e);
        } else {
            println!("✅ Killed tunnel {} (PID: {})", tunnel_id, pid);
        }
    }

    // Update status in database
    update_tunnel_status(conn, tunnel_id, "closed")?;
    println!("📝 Tunnel {} marked as closed in database.", tunnel_id);

    Ok(())
}

async fn delete_tunnel_menu(
    conn: &Connection,
    tunnels: &Mutex<HashMap<i32, tokio::process::Child>>
) -> Result<()> {
    list_tunnels(conn, tunnels).await?;

    let tunnel_id_str = prompt("\n⚠️  DANGER: Enter Tunnel ID to DELETE permanently (or 'C' to cancel): ")?;

    if tunnel_id_str.to_uppercase() == "C" {
        return Ok(());
    }

    let tunnel_id: i32 = tunnel_id_str.parse()
        .map_err(|_| anyhow!("Invalid tunnel ID"))?;

    delete_tunnel(conn, tunnel_id)?;
    println!("🗑️  Tunnel ID {} PERMANENTLY DELETED from history.", tunnel_id);
    Ok(())
}

async fn reopen_tunnels(
    conn: &Connection,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
) -> Result<()> {
    let all_tunnels = load_persisted_tunnels(conn)?;
    let closed_tunnels: Vec<Tunnel> = all_tunnels.into_iter()
        .filter(|t| t.status == "closed")
        .collect();

    if closed_tunnels.is_empty() {
        println!("\nℹ️  No closed tunnels to reopen.");
        return Ok(());
    }

    println!("\n=== 🔄 Reopen Closed Tunnels ===");
    for (i, t) in closed_tunnels.iter().enumerate() {
        println!("[{}] {} -> {}", i + 1, t.server_alias, t.tunnel_spec);
    }
    println!("[A] All | [C] Cancel");

    let choice = prompt("> ")?.to_uppercase();

    if choice == "C" {
        return Ok(());
    } else if choice == "A" {
        for tunnel in closed_tunnels {
            if let Err(e) = launch_ssh_tunnel(conn, Arc::clone(&tunnels), tunnel.clone()).await {
                eprintln!("❌ Failed to reopen tunnel {}: {}", tunnel.id, e);
            }
        }
    } else {
        match choice.parse::<usize>() {
            Ok(idx) if idx > 0 && idx <= closed_tunnels.len() => {
                let tunnel = closed_tunnels[idx - 1].clone();
                launch_ssh_tunnel(conn, tunnels, tunnel).await?;
            }
            _ => println!("❌ Invalid selection."),
        }
    }

    Ok(())
}

async fn show_menu(
    conn: Arc<Mutex<Connection>>,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
) -> Result<bool> {
    let active_count = tunnels.lock().await.len();

    println!("\n=== 🔧 SSH Tunnel Manager ({} Active) ===", active_count);
    println!("[1] Create new tunnel");
    println!("[2] List saved tunnels");
    println!("[3] Close an active tunnel");
    println!("[4] Reopen closed tunnels");
    println!("[A] Add new server");
    println!("[Q] Quit (closes active tunnels)");

    let choice = prompt("\n> ")?.to_uppercase();

    let conn_guard = conn.lock().await;

    match choice.as_str() {
        "1" => create_tunnel(&conn_guard, Arc::clone(&tunnels)).await?,
        "2" => list_tunnels(&conn_guard, &tunnels).await?,
        "3" => kill_tunnel(&conn_guard, Arc::clone(&tunnels)).await?,
        "4" => reopen_tunnels(&conn_guard, Arc::clone(&tunnels)).await?,
        "A" => {
            prompt_new_server(&conn_guard)?;
        }
        "Q" => return Ok(false),
        _ => println!("❌ Invalid choice."),
    }

    Ok(true)
}

async fn cleanup_tunnels(
    conn: Arc<Mutex<Connection>>,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
) {
    let mut tunnels_map = tunnels.lock().await;
    let conn_guard = conn.lock().await;

    let active_ids: Vec<i32> = tunnels_map.keys().copied().collect();

    for tunnel_id in active_ids {
        if let Some(mut child) = tunnels_map.remove(&tunnel_id) {
            let pid = child.id().unwrap_or(0);
            let _ = child.kill().await;
            println!("Killed tunnel {} (PID: {})", tunnel_id, pid);

            if let Err(e) = update_tunnel_status(&conn_guard, tunnel_id, "closed") {
                eprintln!("⚠️  Warning: Failed to update tunnel {} status: {}", tunnel_id, e);
            } else {
                println!("📝 Tunnel {} marked as closed in database.", tunnel_id);
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("\n=== ⚙️  SSH Tunnel Manager (Persistent Edition) ===\n");

    let conn = Arc::new(Mutex::new(setup_db()?));
    let tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // Check for closed tunnels from previous session
    let conn_guard = conn.lock().await;
    let has_closed = load_persisted_tunnels(&conn_guard)?
        .iter()
        .any(|t| t.status == "closed");
    drop(conn_guard);

    if has_closed {
        println!("ℹ️  Found closed tunnels from previous session.");
        let reopen_choice = prompt("Would you like to reopen them now? (y/N): ")?.to_uppercase();
        if reopen_choice == "Y" {
            let conn_guard = conn.lock().await;
            reopen_tunnels(&conn_guard, Arc::clone(&tunnels)).await?;
        }
    }

    // Setup Ctrl+C handler
    let tunnels_clone = Arc::clone(&tunnels);
    let conn_clone = Arc::clone(&conn);

    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.expect("Failed to listen for Ctrl+C");
        println!("\n\n🛑 Caught Ctrl+C. Shutting down and persisting tunnel state...");
        cleanup_tunnels(conn_clone, tunnels_clone).await;
        std::process::exit(0);
    });

    // Main menu loop
    loop {
        match show_menu(Arc::clone(&conn), Arc::clone(&tunnels)).await {
            Ok(true) => continue,
            Ok(false) => {
                println!("\n🧹 Shutting down and persisting tunnel state...");
                cleanup_tunnels(Arc::clone(&conn), Arc::clone(&tunnels)).await;
                break;
            }
            Err(e) => eprintln!("Error: {}", e),
        }
    }

    println!("\n👋 Goodbye!");
    Ok(())
}
