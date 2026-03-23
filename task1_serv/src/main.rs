use std::net::{TcpListener, TcpStream};
use std::io::Read;
use prost::Message;
use std::thread;
use std::error::Error;
use std::sync::Arc;
use prost_types::Timestamp;
use chrono::{Utc, Local};
use sqlx::{PgPool, postgres::PgPoolOptions};

mod pb {
    include!(concat!(env!("OUT_DIR"), "/data.rs"));
}

mod db;

use tokio::runtime::Handle;

fn handle_client(mut stream: TcpStream, pool: Arc<PgPool>) -> Result<(), Box<dyn Error>> {
    println!("Incoming connection from: {}", stream.peer_addr()?);
    
    let mut buf = [0; 1024];
    
    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                println!("Client closed connection");
                return Ok(());
            }
            Ok(n) => {
                println!("Received {} bytes from client", n);
                
                match pb::SensorData::decode_length_delimited(&buf[..n]) {
                    Ok(sensor_data) => {
                        println!("Successfully decoded SensorData:");
                        println!("Temperature: {}°F", sensor_data.temperature);
                        println!("Humidity: {}%", sensor_data.humidity);

                  
                        let timestamp = if let Some(ts) = sensor_data.time_ts {
                            if let Some(dt) = chrono::DateTime::from_timestamp(ts.seconds, ts.nanos as u32) {
                                let local_dt = dt.with_timezone(&Local);
                                println!("Timestamp: {}", local_dt.format("%Y-%m-%d %H:%M:%S"));
                                local_dt
                            } else {
                                println!("Invalid timestamp, using current time");
                                Local::now()
                            }
                        } else {
                            println!("No timestamp provided, using current time");
                            Local::now()
                        };

                        let pool = pool.clone();
                        
                 
                        tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .unwrap()
                            .block_on(async {
                                if let Err(e) = db::insert_sensor_data(
                                    &pool, 
                                    sensor_data.temperature as i32, 
                                    sensor_data.humidity as i32, 
                                    timestamp  
                                ).await {
                                    eprintln!("Failed to save to database: {}", e);
                                }
                            });
                    }
                    Err(e) => {
                        eprintln!("Failed to decode: {}", e);
                    }
                }
            }
            Err(e) => {
                eprintln!("Error reading from socket: {}", e);
                return Err(e.into());
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
   
    let admin_url = "postgres://postgres:password@localhost:7080/postgres?client_encoding=UTF8";
    println!("Testing connection to postgres database on port 7080...");
    
    match PgPoolOptions::new()
        .max_connections(1)
        .connect(admin_url)
        .await 
    {
        Ok(admin_pool) => {
            println!("Connected to postgres database");
            
  
            let row = sqlx::query("SELECT 1 FROM pg_database WHERE datname = 'sensor_db'")
                .fetch_optional(&admin_pool)
                .await?;
            
            if row.is_none() {
                println!("Creating sensor_db database...");
                sqlx::query("CREATE DATABASE sensor_db")
                    .execute(&admin_pool)
                    .await?;
                println!("Database sensor_db created");
            }
            
            drop(admin_pool); 
        }
        Err(e) => {
            eprintln!("Failed to connect to postgres database: {}", e);
            return Err(e.into());
        }
    }
    
    let database_url = "postgres://postgres:password@localhost:7080/sensor_db?client_encoding=UTF8";
    println!("Connecting to sensor_db...");
    
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(database_url)
        .await
        .map_err(|e| {
            eprintln!("Failed to connect to sensor_db: {}", e);
            e
        })?;
    
    println!("Database connected successfully");

    db::init_database(&pool).await?;
    
    let pool = Arc::new(pool);
    let listener = TcpListener::bind("0.0.0.0:8090")?;
    println!("Server listening on port 8090");
    
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let pool_clone = Arc::clone(&pool);
                thread::spawn(move || {
                    if let Err(e) = handle_client(stream, pool_clone) {
                        eprintln!("Error handling client: {}", e);
                    }
                });
            }
            Err(e) => {
                eprintln!("Failed to accept connection: {}", e);
            }
        }
    }
    
    Ok(())
}