use std::net::TcpStream;
use std::io::{Write};
use std::thread;
use std::time::Duration;
use prost_types::Timestamp;
use chrono::{Utc, Local};
use rand::{thread_rng, Rng};     
use bytes::{BytesMut};
use prost::Message;

mod pb{
    include!(concat!(env!("OUT_DIR"), "/data.rs"));
}

fn main() {

    let mut stream = match TcpStream::connect("127.0.0.1:8090") {
        Ok(s) => {
            println!("Connected to server");
            s
        }
        Err(e) => {
            eprintln!("Failed to connect to server: {}", e);
            return;
        }
    };
    
    let mut rng = thread_rng();  
    loop {
      
        let temp = rng.gen_range(70..=90);
        let hygro = rng.gen_range(50..=80);
        let now=Local::now();
        let conv_now=now.with_timezone(&Utc);
        let ts= Timestamp{
            seconds:conv_now.timestamp(),
            nanos:conv_now.timestamp_subsec_nanos() as i32
        };
        let msg= pb::SensorData{
            temperature:temp,
            humidity:hygro,
            time_ts:Some(ts)

        };
        
        println!("Sending: ...");
        
        let mut buf = BytesMut::with_capacity(1024);
        msg.encode_length_delimited(&mut buf);


        if let Err(e) = stream.write_all(&buf) {
            eprintln!("Error writing to server: {}", e);
            break;
        }
        
        println!("Successfully sended");
        
 
        thread::sleep(Duration::from_secs(5));
    }
    
    println!("Client finished");
}

