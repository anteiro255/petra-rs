pub fn init_logger(cfg: super::config::LogConfig) {
    let max_level = match cfg.level {
        super::config::LogLevel::Debug => tracing_subscriber::filter::LevelFilter::DEBUG,
        super::config::LogLevel::Info => tracing_subscriber::filter::LevelFilter::INFO,
        super::config::LogLevel::Warn => tracing_subscriber::filter::LevelFilter::WARN,
        super::config::LogLevel::Error => tracing_subscriber::filter::LevelFilter::ERROR,
        super::config::LogLevel::Off => tracing_subscriber::filter::LevelFilter::OFF,
    };

    let _ = tracing_subscriber::fmt()
        .with_max_level(max_level)
        .try_init();
}
