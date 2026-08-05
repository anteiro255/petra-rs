use std::{env, net::SocketAddr, time::Duration};

#[derive(Debug)]
pub enum Error {
    NotPresent {
        variable: &'static str,
    },
    Invalid {
        variable: &'static str,
        value: String,
    },
}

pub trait DoOrLog<T> {
    fn do_or_log<F>(self, callback: F)
    where
        F: FnOnce(T);
}

impl<T> DoOrLog<T> for Result<T, Error> {
    fn do_or_log<F>(self, callback: F)
    where
        F: FnOnce(T),
    {
        match self {
            Ok(value) => callback(value),
            Err(Error::NotPresent { variable }) => {
                tracing::debug!(
                    env_var = variable,
                    "environment variable is not set; using default"
                );
            }
            Err(Error::Invalid { variable, value }) => {
                tracing::error!(env_var = variable, value = %value, "invalid environment variable; using default");
            }
        }
    }
}

pub fn load_string(var: &'static str) -> Result<String, Error> {
    match env::var(var) {
        Ok(value) => Ok(value),
        Err(env::VarError::NotPresent) => Err(Error::NotPresent { variable: var }),
        Err(env::VarError::NotUnicode(_)) => Err(Error::Invalid {
            variable: var,
            value: "non-UTF-8 value".to_owned(),
        }),
    }
}

pub fn load_bool(var: &'static str) -> Result<bool, Error> {
    match load_string(var)?.as_str() {
        "0" => Ok(false),
        "1" => Ok(true),
        value => Err(Error::Invalid {
            variable: var,
            value: value.to_owned(),
        }),
    }
}

pub fn load_u32(var: &'static str) -> Result<u32, Error> {
    load_string(var)?.parse().map_err(|_| Error::Invalid {
        variable: var,
        value: "invalid u32".to_owned(),
    })
}

pub fn load_u64(var: &'static str) -> Result<u64, Error> {
    load_string(var)?.parse().map_err(|_| Error::Invalid {
        variable: var,
        value: "invalid u64".to_owned(),
    })
}

pub fn load_optional_duration(var: &'static str) -> Result<Option<Duration>, Error> {
    match load_string(var)?.as_str() {
        "off" => Ok(None),
        value => humantime::parse_duration(value)
            .map(Some)
            .map_err(|_| Error::Invalid {
                variable: var,
                value: value.to_owned(),
            }),
    }
}

pub fn load_duration(var: &'static str) -> Result<Duration, Error> {
    humantime::parse_duration(&load_string(var)?).map_err(|_| Error::Invalid {
        variable: var,
        value: "invalid duration".to_owned(),
    })
}

pub fn load_socket_addr(var: &'static str) -> Result<SocketAddr, Error> {
    load_string(var)?.parse().map_err(|_| Error::Invalid {
        variable: var,
        value: "invalid socket address".to_owned(),
    })
}

pub fn load_path(var: &'static str) -> Result<std::path::PathBuf, Error> {
    Ok(std::path::PathBuf::from(load_string(var)?))
}
