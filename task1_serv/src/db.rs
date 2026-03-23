use std::error::Error;
use sqlx::PgPool;
use chrono::{DateTime, Local, Utc};





pub async fn init_database(pool: &PgPool) -> Result<(), Box<dyn Error>> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS sensor (
            id SERIAL PRIMARY KEY,
            temperature INTEGER NOT NULL,
            humidity INTEGER NOT NULL,
            timestamp TIMESTAMP NOT NULL
        )
        "#
    ).execute(pool).await?;
    
    println!("Sensor table created or already exists");
    Ok(())
}

pub async fn insert_sensor_data(
    pool: &PgPool, 
    temperature: i32, 
    humidity: i32,
    timestamp: DateTime<Local>  
) -> Result<(), Box<dyn Error>> {
    sqlx::query(
        r#"
        INSERT INTO sensor (temperature, humidity, timestamp) 
        VALUES ($1, $2, $3)
        "#
    )
    .bind(temperature)
    .bind(humidity)
    .bind(timestamp)
    .execute(pool)
    .await?;
    
    println!("Data saved to database: temp={}, hum={}", temperature, humidity);
    Ok(())
}
