use petra_rs::app;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tokio_uring::start(async {
        app::log::init_logger(app::config::LogConfig::from_env());
        app::App::new(app::config::AppConfig::from_env()?)
            .await?
            .run()
            .await?;
        Ok(())
    })
}
