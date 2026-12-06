/// 环境变量名。配置和数据库只保存这个名字，不保存密钥本身。
pub fn is_env_var_name(value: &str) -> bool {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphabetic() || first == '_' => {}
        _ => return false,
    }
    !value.is_empty()
        && value.len() <= 128
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_env_names_and_rejects_raw_secrets() {
        assert!(is_env_var_name("OPENAI_API_KEY"));
        assert!(is_env_var_name("_MASTER"));
        assert!(!is_env_var_name(""));
        assert!(!is_env_var_name("sk-live-secret"));
        assert!(!is_env_var_name("1PASSWORD"));
        assert!(!is_env_var_name("has space"));
    }
}
