use petra_rs::app;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    app::log::init_logger(app::config::LogConfig::from_env());
    app::App::new(app::config::AppConfig::from_env()?)
        .await?
        .run()
        .await?;
    Ok(())
}
