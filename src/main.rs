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
struct ActiveTunnel {
    tunnel_id: i32,
    server_alias: String,
    tunnel_spec: String,
    pid: u32,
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
             process_id INTEGER NOT NULL,
             FOREIGN KEY(server_id) REFERENCES servers(id)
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

    let servers: Result<Vec<Server>, _> = server_iter.collect();
    Ok(servers?)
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

fn save_tunnel(conn: &Connection, server_id: i32, tunnel_spec: &str, pid: u32) -> Result<i32> {
    conn.execute(
        "INSERT INTO tunnels (server_id, tunnel_spec, process_id) VALUES (?1, ?2, ?3)",
        params![server_id, tunnel_spec, pid],
    )?;
    Ok(conn.last_insert_rowid() as i32)
}

fn delete_tunnel(conn: &Connection, tunnel_id: i32) -> Result<()> {
    conn.execute("DELETE FROM tunnels WHERE id = ?1", params![tunnel_id])?;
    Ok(())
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
    let user_at_host = prompt("Enter SSH connection string (user@host:port, default port 22): ")?;

    if alias.is_empty() || user_at_host.is_empty() {
        return Err(anyhow!("Alias or host cannot be empty."));
    }

    let server = save_server(conn, &alias, &user_at_host)?;
    println!("✅ Server '{}' added.", server.alias);
    Ok(server)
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
    let remote_host = prompt("Remote host (default: localhost): ")?;
    let remote_port = prompt("Remote port (e.g., 5432): ")?;

    let remote_host = if remote_host.is_empty() { "localhost".to_string() } else { remote_host };

    if local_port.is_empty() || remote_port.is_empty() {
        return Err(anyhow!("Local port and remote port are required."));
    }

    Ok(format!("-L {}:{}:{}", local_port, remote_host, remote_port))
}

fn build_remote() -> Result<String> {
    let remote_port = prompt("Remote port (e.g., 8080): ")?;
    let local_host = prompt("Local host (default: localhost): ")?;
    let local_port = prompt("Local port (e.g., 5432): ")?;

    let local_host = if local_host.is_empty() { "localhost".to_string() } else { local_host };

    if remote_port.is_empty() || local_port.is_empty() {
        return Err(anyhow!("Remote port and local port are required."));
    }

    Ok(format!("-R {}:{}:{}", remote_port, local_host, local_port))
}

fn build_dynamic() -> Result<String> {
    let local_socks_port = prompt("Local SOCKS port (e.g., 1080): ")?;

    if local_socks_port.is_empty() {
        return Err(anyhow!("Local SOCKS port is required."));
    }

    Ok(format!("-D {}", local_socks_port))
}

async fn create_tunnel(
    conn: &Connection,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
    active_tunnels: Arc<Mutex<Vec<ActiveTunnel>>>,
) -> Result<()> {
    // 1. Select/Add Server
    let server = match select_server(&conn) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Error selecting server: {}", e);
            return Ok(());
        }
    };

    // 2. Select Tunnel Type
    println!("\n--- Select Tunnel Type ---");
    println!("[1] Local Forwarding (-L)");
    println!("[2] Remote Forwarding (-R)");
    println!("[3] Dynamic SOCKS (-D)");

    let choice = prompt("> ")?;

    let tunnel_arg = match choice.as_str() {
        "1" => build_local()?,
        "2" => build_remote()?,
        "3" => build_dynamic()?,
        _ => {
            println!("Invalid choice.");
            return Ok(());
        }
    };

    // 3. Build and Launch SSH Command
    let server_arg = server.user_at_host.clone();

    let parts: Vec<&str> = tunnel_arg.splitn(2, ' ').collect();
    if parts.len() != 2 {
        return Err(anyhow!("Internal error: Invalid tunnel argument format."));
    }
    let flag = parts[0];
    let spec = parts[1];

    let mut cmd = Command::new("ssh");
    cmd.arg("-N")
       .arg(flag)
       .arg(spec)
       .arg(&server_arg);

    println!("\n🚀 Launching tunnel:");
    println!("-> ssh -N {} {} {}", flag, spec, server_arg);

    let child = tokio::process::Command::from(cmd).spawn()?;
    let pid = child.id().ok_or_else(|| anyhow!("Failed to get process ID"))? as u32;

    // 4. Record Tunnel and PID in DB
    let tunnel_id = save_tunnel(&conn, server.id, &tunnel_arg, pid)?;

    println!("\n✅ Tunnel launched! Process ID: {}", pid);
    println!("Tunnel ID: {}", tunnel_id);

    // Store the child process
    tunnels.lock().await.insert(tunnel_id, child);
    
    // Store tunnel info
    active_tunnels.lock().await.push(ActiveTunnel {
        tunnel_id,
        server_alias: server.alias,
        tunnel_spec: tunnel_arg,
        pid,
    });

    Ok(())
}

async fn list_tunnels(active_tunnels: Arc<Mutex<Vec<ActiveTunnel>>>) {
    let tunnels = active_tunnels.lock().await;
    
    if tunnels.is_empty() {
        println!("\n📋 No active tunnels.");
        return;
    }

    println!("\n📋 Active Tunnels:");
    println!("{:-<80}", "");
    for tunnel in tunnels.iter() {
        println!("[ID: {}] {} | {} | PID: {}", 
            tunnel.tunnel_id, 
            tunnel.server_alias, 
            tunnel.tunnel_spec,
            tunnel.pid
        );
    }
    println!("{:-<80}", "");
}

async fn kill_tunnel(
    conn: &Connection,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
    active_tunnels: Arc<Mutex<Vec<ActiveTunnel>>>,
) -> Result<()> {
    list_tunnels(active_tunnels.clone()).await;
    
    let tunnel_id_str = prompt("\nEnter Tunnel ID to kill: ")?;
    let tunnel_id: i32 = tunnel_id_str.parse()
        .map_err(|_| anyhow!("Invalid tunnel ID"))?;

    let mut tunnels_map = tunnels.lock().await;
    
    if let Some(mut child) = tunnels_map.remove(&tunnel_id) {
        if let Err(e) = child.kill().await {
            eprintln!("⚠️ Warning: Could not kill SSH process: {}", e);
        } else {
            println!("✅ Killed tunnel {} (PID: {})", tunnel_id, child.id().unwrap_or(0));
        }
        
        // Remove from active tunnels list
        let mut active = active_tunnels.lock().await;
        active.retain(|t| t.tunnel_id != tunnel_id);
        
        // Remove from database
        delete_tunnel(conn, tunnel_id)?;
    } else {
        println!("❌ Tunnel ID {} not found.", tunnel_id);
    }

    Ok(())
}

async fn show_menu(
    conn: Arc<Mutex<Connection>>,
    tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>>,
    active_tunnels: Arc<Mutex<Vec<ActiveTunnel>>>,
) -> Result<bool> {
    println!("\n=== 🔧 SSH Tunnel Manager ===");
    println!("[1] Create new tunnel");
    println!("[2] List active tunnels");
    println!("[3] Kill a tunnel");
    println!("[Q] Quit (kills all tunnels)");
    
    let choice = prompt("\n> ")?.to_uppercase();

    match choice.as_str() {
        "1" => {
            let conn_guard = conn.lock().await;
            create_tunnel(&conn_guard, tunnels, active_tunnels).await?;
        }
        "2" => {
            list_tunnels(active_tunnels).await;
        }
        "3" => {
            let conn_guard = conn.lock().await;
            kill_tunnel(&conn_guard, tunnels, active_tunnels).await?;
        }
        "Q" => {
            return Ok(false);
        }
        _ => {
            println!("❌ Invalid choice.");
        }
    }

    Ok(true)
}

#[tokio::main]
async fn main() -> Result<()> {
    println!("\n=== ⚙️ SSH Tunnel Manager (Multi-Tunnel Edition) ===\n");
    let conn = Arc::new(Mutex::new(setup_db()?));
    let tunnels: Arc<Mutex<HashMap<i32, tokio::process::Child>>> = Arc::new(Mutex::new(HashMap::new()));
    let active_tunnels: Arc<Mutex<Vec<ActiveTunnel>>> = Arc::new(Mutex::new(Vec::new()));

    // Setup Ctrl+C handler
    let tunnels_clone = Arc::clone(&tunnels);
    let active_tunnels_clone = Arc::clone(&active_tunnels);
    let conn_clone = Arc::clone(&conn);
    
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.unwrap();
        println!("\n\n🧹 Cleaning up all tunnels...");
        
        let mut tunnels_map = tunnels_clone.lock().await;
        let active = active_tunnels_clone.lock().await;
        let conn_guard = conn_clone.lock().await;
        
        for tunnel in active.iter() {
            if let Some(mut child) = tunnels_map.remove(&tunnel.tunnel_id) {
                let _ = child.kill().await;
                println!("Killed tunnel {} (PID: {})", tunnel.tunnel_id, tunnel.pid);
                let _ = delete_tunnel(&conn_guard, tunnel.tunnel_id);
            }
        }
        
        std::process::exit(0);
    });

    // Main menu loop
    loop {
        match show_menu(Arc::clone(&conn), Arc::clone(&tunnels), Arc::clone(&active_tunnels)).await {
            Ok(true) => continue,
            Ok(false) => {
                println!("\n🧹 Shutting down and cleaning up tunnels...");
                
                let mut tunnels_map = tunnels.lock().await;
                let active = active_tunnels.lock().await;
                let conn_guard = conn.lock().await;
                
                for tunnel in active.iter() {
                    if let Some(mut child) = tunnels_map.remove(&tunnel.tunnel_id) {
                        let _ = child.kill().await;
                        println!("Killed tunnel {} (PID: {})", tunnel.tunnel_id, tunnel.pid);
                        let _ = delete_tunnel(&conn_guard, tunnel.tunnel_id);
                    }
                }
                
                break;
            }
            Err(e) => {
                eprintln!("Error: {}", e);
            }
        }
    }

    println!("\n👋 Goodbye!");
    Ok(())
}