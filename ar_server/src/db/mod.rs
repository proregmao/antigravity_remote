use sqlx::{sqlite::SqliteConnectOptions, SqlitePool};
use std::str::FromStr;
use tracing::info;

pub async fn init_db(database_url: &str) -> anyhow::Result<SqlitePool> {
    let opts = SqliteConnectOptions::from_str(database_url)?
        .create_if_missing(true);
    
    let pool = SqlitePool::connect_with(opts).await?;
    
    // 创建基础表结构
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS devices (
            id TEXT PRIMARY KEY,
            hostname TEXT NOT NULL,
            public_key TEXT,
            last_online DATETIME DEFAULT CURRENT_TIMESTAMP,
            ip_address TEXT,
            ip_address TEXT,
            location TEXT,
            remark TEXT
        )"
    )
    .execute(&pool)
    .await?;

    // 尝试添加新字段 (如果不存在)
    let _ = sqlx::query("ALTER TABLE devices ADD COLUMN ip_address TEXT").execute(&pool).await;
    let _ = sqlx::query("ALTER TABLE devices ADD COLUMN ip_address TEXT").execute(&pool).await;
    let _ = sqlx::query("ALTER TABLE devices ADD COLUMN location TEXT").execute(&pool).await;
    let _ = sqlx::query("ALTER TABLE devices ADD COLUMN remark TEXT").execute(&pool).await;
    
    info!("数据库初始化成功: {}", database_url);
    Ok(pool)
}
