use personal_agent_pi_ai::{
    default_env_var_name, redact_diagnostic, sanitize_url_for_log, ApiKind, AuthError,
    CatalogError, CompatibleModel, Credential, CredentialProvider, EnvCredentialResolver,
    InputModality, MaxTokensField, MemoryEnv, ModelFilter, ModelSpec, Pricing, PricingTier,
    ProviderRegistry, SecretString, ThinkingLevel, Usage, REDACTED,
};
use std::sync::Arc;

fn builtin() -> ProviderRegistry {
    ProviderRegistry::builtin()
}

#[test]
fn builtin_catalog_covers_three_families_and_fourteen_models() {
    let registry = builtin();
    assert_eq!(registry.len(), 14);
    assert_eq!(registry.providers(), vec!["anthropic", "google", "openai"]);
    let mut openai = 0;
    let mut anthropic = 0;
    let mut google = 0;
    for model in registry.models() {
        assert!(!model.base_url.is_empty());
        assert!(model.base_url.starts_with("https://"));
        assert!(model.context_window >= model.max_tokens);
        assert!(model.tools);
        assert!(model.input.contains(&InputModality::Text));
        assert!(model.input.contains(&InputModality::Image));
        assert!(model.validate_public().is_ok());
        match model.api {
            ApiKind::OpenAiCompletions => {
                assert_eq!(model.provider, "openai");
                openai += 1;
            }
            ApiKind::AnthropicMessages => {
                assert_eq!(model.provider, "anthropic");
                anthropic += 1;
            }
            ApiKind::GoogleGenerativeAi => {
                assert_eq!(model.provider, "google");
                google += 1;
            }
        }
    }
    assert_eq!((openai, anthropic, google), (8, 3, 3));
}

#[test]
fn preset_capabilities_limits_and_prices_are_data_driven() {
    let registry = builtin();
    let gpt4o = registry.get("openai", "gpt-4o").unwrap();
    assert_eq!(gpt4o.name, "GPT-4o");
    assert_eq!(gpt4o.api, ApiKind::OpenAiCompletions);
    assert_eq!(gpt4o.context_window, 128_000);
    assert_eq!(gpt4o.max_tokens, 16_384);
    assert!(!gpt4o.reasoning);
    assert!(gpt4o.thinking_levels.is_empty());
    assert_eq!(gpt4o.pricing.input_micros_per_million, 2_500_000);
    assert_eq!(gpt4o.pricing.output_micros_per_million, 10_000_000);
    assert_eq!(gpt4o.pricing.cache_read_micros_per_million, 1_250_000);
    assert_eq!(
        gpt4o.max_tokens_field,
        Some(MaxTokensField::MaxCompletionTokens)
    );
    assert!(gpt4o.stream_usage);

    let gpt5 = registry.get("openai", "gpt-5").unwrap();
    assert!(gpt5.reasoning);
    assert_eq!(
        gpt5.thinking_levels,
        vec![
            ThinkingLevel::Minimal,
            ThinkingLevel::Low,
            ThinkingLevel::Medium,
            ThinkingLevel::High
        ]
    );
    assert_eq!(gpt5.context_window, 400_000);
    assert_eq!(gpt5.max_tokens, 128_000);
    assert_eq!(gpt5.pricing.cache_read_micros_per_million, 125_000);

    let o3 = registry.get("openai", "o3").unwrap();
    assert_eq!(
        o3.thinking_levels,
        vec![
            ThinkingLevel::Low,
            ThinkingLevel::Medium,
            ThinkingLevel::High
        ]
    );
    assert_eq!(o3.input, vec![InputModality::Text, InputModality::Image]);

    let haiku = registry.get("anthropic", "claude-haiku-4-5").unwrap();
    assert_eq!(haiku.api, ApiKind::AnthropicMessages);
    assert_eq!(haiku.name, "Claude Haiku 4.5");
    assert_eq!(haiku.context_window, 200_000);
    assert_eq!(haiku.max_tokens, 64_000);
    assert_eq!(haiku.pricing.input_micros_per_million, 1_000_000);
    assert_eq!(haiku.pricing.output_micros_per_million, 5_000_000);
    assert_eq!(haiku.pricing.cache_write_micros_per_million, 1_250_000);
    assert_eq!(
        haiku.thinking_levels,
        vec![
            ThinkingLevel::Low,
            ThinkingLevel::Medium,
            ThinkingLevel::High
        ]
    );

    let gemini = registry.get("google", "gemini-2.5-pro").unwrap();
    assert_eq!(gemini.api, ApiKind::GoogleGenerativeAi);
    assert_eq!(gemini.context_window, 1_048_576);
    assert_eq!(gemini.max_tokens, 65_536);
    assert_eq!(gemini.pricing.tiers.len(), 1);
    assert_eq!(gemini.pricing.tiers[0].input_tokens_above, 200_000);
    assert_eq!(gemini.pricing.tiers[0].input_micros_per_million, 2_500_000);
    assert_eq!(
        registry
            .get("google", "gemini-2.5-flash")
            .unwrap()
            .pricing
            .output_micros_per_million,
        2_500_000
    );
    assert_eq!(
        registry
            .get("google", "gemini-2.5-flash-lite")
            .unwrap()
            .max_tokens,
        65_536
    );
}

#[test]
fn model_serialization_never_contains_credential_fields() {
    let registry = builtin();
    let json = serde_json::to_string(registry.models()).unwrap();
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    fn scan(value: &serde_json::Value) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map {
                    let lower = key.to_ascii_lowercase();
                    for forbidden in [
                        "apikey",
                        "api_key",
                        "secret",
                        "password",
                        "authorization",
                        "credential",
                    ] {
                        assert!(
                            !lower.contains(forbidden),
                            "unexpected credential-like field: {key}"
                        );
                    }
                    scan(child);
                }
            }
            serde_json::Value::Array(items) => items.iter().for_each(scan),
            _ => {}
        }
    }
    scan(&value);
    let spec = ModelSpec::new(
        "local",
        "m1",
        ApiKind::OpenAiCompletions,
        "http://127.0.0.1:8080/v1",
    );
    let json = serde_json::to_string(&spec).unwrap();
    assert!(!json.contains("apiKey"));
    assert!(!json.contains("secret"));
}

#[test]
fn resolve_and_query_filter_capabilities() {
    let registry = builtin();
    assert_eq!(registry.resolve("openai/gpt-5").unwrap().id, "gpt-5");
    assert_eq!(
        registry
            .resolve("anthropic/claude-opus-4-5")
            .unwrap()
            .provider,
        "anthropic"
    );
    assert!(registry.resolve("openai/missing").is_none());
    assert!(registry.resolve("nope").is_none());

    let openai = registry.query(&ModelFilter {
        api: Some(ApiKind::OpenAiCompletions),
        ..Default::default()
    });
    assert_eq!(openai.len(), 8);
    let reasoning = registry.query(&ModelFilter {
        reasoning: Some(true),
        ..Default::default()
    });
    assert_eq!(reasoning.len(), 10);
    assert!(reasoning.iter().all(|m| m.reasoning));
    let non_reasoning = registry.query(&ModelFilter {
        reasoning: Some(false),
        ..Default::default()
    });
    assert_eq!(non_reasoning.len(), 4);
    assert!(non_reasoning.iter().all(|m| !m.reasoning));
    let vision = registry.query(&ModelFilter {
        input: Some(InputModality::Image),
        ..Default::default()
    });
    assert_eq!(vision.len(), 14);
    let long_context = registry.query(&ModelFilter {
        min_context_window: Some(1_000_000),
        ..Default::default()
    });
    assert_eq!(long_context.len(), 5);
    let gemini = registry.query(&ModelFilter {
        text: Some("GEMINI".to_owned()),
        ..Default::default()
    });
    assert_eq!(gemini.len(), 3);
    assert!(gemini.iter().all(|m| m.provider == "google"));
    let named = registry.query(&ModelFilter {
        text: Some("claude opus".to_owned()),
        ..Default::default()
    });
    assert_eq!(named.len(), 1);
    assert_eq!(named[0].id, "claude-opus-4-5");
    let anthropic = registry.query(&ModelFilter {
        provider: Some("anthropic".to_owned()),
        ..Default::default()
    });
    assert_eq!(anthropic.len(), 3);
    let no_tools = registry.query(&ModelFilter {
        tools: Some(false),
        ..Default::default()
    });
    assert!(no_tools.is_empty());
}

#[test]
fn pricing_cost_is_deterministic_with_cache_and_tiers() {
    let usage = Usage {
        input_tokens: 1000,
        output_tokens: 500,
        cache_read_tokens: 200,
        cache_write_tokens: 100,
        reasoning_tokens: 50,
        cost: None,
    };
    let pricing = Pricing {
        input_micros_per_million: 1_000_000,
        output_micros_per_million: 4_000_000,
        cache_read_micros_per_million: 250_000,
        cache_write_micros_per_million: 2_000_000,
        tiers: Vec::new(),
    };
    let cost = pricing.cost_for(&usage);
    assert_eq!(cost.input_micros, 1000);
    assert_eq!(cost.output_micros, 2000);
    assert_eq!(cost.cache_read_micros, 50);
    assert_eq!(cost.cache_write_micros, 200);
    assert_eq!(cost.total_micros, 3250);

    let rounding = Pricing {
        input_micros_per_million: 500_000,
        output_micros_per_million: 1_500_000,
        cache_read_micros_per_million: 0,
        cache_write_micros_per_million: 0,
        tiers: Vec::new(),
    };
    let small = Usage {
        input_tokens: 1,
        output_tokens: 1,
        ..Usage::default()
    };
    let cost = rounding.cost_for(&small);
    assert_eq!(cost.input_micros, 1); // 0.5 rounds half up
    assert_eq!(cost.output_micros, 2); // 1.5 rounds half up
    assert_eq!(cost.total_micros, 3);

    let gemini = builtin()
        .get("google", "gemini-2.5-pro")
        .unwrap()
        .pricing
        .clone();
    assert_eq!(
        gemini
            .cost_for(&Usage {
                input_tokens: 100_000,
                output_tokens: 1_000,
                cache_read_tokens: 50_000,
                ..Usage::default()
            })
            .total_micros,
        141_250
    );
    let tiered = gemini.cost_for(&Usage {
        input_tokens: 100_000,
        output_tokens: 1_000,
        cache_read_tokens: 100_000,
        ..Usage::default()
    });
    assert_eq!(tiered.input_micros, 250_000);
    assert_eq!(tiered.output_micros, 15_000);
    assert_eq!(tiered.cache_read_micros, 25_000);
    assert_eq!(tiered.total_micros, 290_000);

    let custom = Pricing {
        input_micros_per_million: 0,
        output_micros_per_million: 0,
        cache_read_micros_per_million: 0,
        cache_write_micros_per_million: 0,
        tiers: vec![PricingTier {
            input_tokens_above: 10,
            input_micros_per_million: 2_000_000,
            output_micros_per_million: 0,
            cache_read_micros_per_million: 0,
            cache_write_micros_per_million: 0,
        }],
    };
    assert_eq!(
        custom
            .cost_for(&Usage {
                input_tokens: 9,
                ..Usage::default()
            })
            .input_micros,
        0
    );
    assert_eq!(
        custom
            .cost_for(&Usage {
                input_tokens: 10,
                ..Usage::default()
            })
            .input_micros,
        20
    );
}

#[test]
fn compatible_endpoints_register_openai_and_anthropic_shapes() {
    let mut registry = ProviderRegistry::empty();
    assert!(registry.is_empty());
    registry
        .register_compatible(
            "local-openai",
            ApiKind::OpenAiCompletions,
            "http://127.0.0.1:18080/v1",
            &[
                CompatibleModel::new("local-smart")
                    .named("Local Smart")
                    .limits(32_768, 4_096)
                    .reasoning(true)
                    .input(vec![InputModality::Text, InputModality::Image])
                    .max_tokens_field(MaxTokensField::MaxTokens)
                    .stream_usage(false),
                CompatibleModel::new("local-fast"),
            ],
        )
        .unwrap();
    registry
        .register_compatible(
            "local-claude",
            ApiKind::AnthropicMessages,
            "http://127.0.0.1:18081",
            &[CompatibleModel::new("proxy-model").reasoning(false)],
        )
        .unwrap();
    assert_eq!(registry.providers(), vec!["local-claude", "local-openai"]);
    let smart = registry.get("local-openai", "local-smart").unwrap();
    assert_eq!(smart.name, "Local Smart");
    assert_eq!(smart.api, ApiKind::OpenAiCompletions);
    assert_eq!(smart.base_url, "http://127.0.0.1:18080/v1");
    assert_eq!(smart.context_window, 32_768);
    assert_eq!(smart.max_tokens, 4_096);
    assert!(smart.reasoning);
    assert_eq!(smart.thinking_levels, ThinkingLevel::all());
    assert_eq!(smart.max_tokens_field, Some(MaxTokensField::MaxTokens));
    assert!(!smart.stream_usage);
    let fast = registry.get("local-openai", "local-fast").unwrap();
    assert_eq!(fast.name, "local-fast");
    assert_eq!(fast.context_window, 128_000);
    assert_eq!(fast.max_tokens, 4_096);
    assert_eq!(fast.input, vec![InputModality::Text]);
    assert!(!fast.reasoning);
    let claude = registry.get("local-claude", "proxy-model").unwrap();
    assert_eq!(claude.api, ApiKind::AnthropicMessages);

    let err = registry
        .register_compatible(
            "bad-google",
            ApiKind::GoogleGenerativeAi,
            "https://example.test/v1beta",
            &[CompatibleModel::new("m")],
        )
        .unwrap_err();
    assert!(matches!(err, CatalogError::UnsupportedCompatibleApi { .. }));
    assert!(registry.get("bad-google", "m").is_none());
}

#[test]
fn registration_validates_urls_models_and_is_atomic() {
    let base = "http://127.0.0.1:1234/v1";
    for bad_url in [
        "ftp://example.test/v1",
        "https://user:secret-pass@example.test/v1",
        "https://example.test/v1?key=abc",
        "https://example.test/v1#frag",
        "file:///tmp/model",
        "not a url",
    ] {
        let mut registry = ProviderRegistry::empty();
        let err = registry
            .register_compatible(
                "local",
                ApiKind::OpenAiCompletions,
                bad_url,
                &[CompatibleModel::new("m")],
            )
            .unwrap_err();
        let text = err.to_string();
        assert!(
            !text.contains("secret-pass"),
            "error leaked embedded credentials: {text}"
        );
        assert!(registry.is_empty());
    }

    let mut registry = ProviderRegistry::empty();
    let err = registry
        .register_compatible(
            "local",
            ApiKind::OpenAiCompletions,
            base,
            &[
                CompatibleModel::new("good"),
                CompatibleModel::new("bad-zero").max_tokens(0),
            ],
        )
        .unwrap_err();
    assert!(matches!(err, CatalogError::InvalidModel { .. }));
    assert!(registry.is_empty());

    let err = registry
        .register_compatible("local", ApiKind::OpenAiCompletions, base, &[])
        .unwrap_err();
    assert!(matches!(err, CatalogError::InvalidModel { .. }));

    let mut registry = ProviderRegistry::empty();
    let err = registry
        .register_compatible(
            "local",
            ApiKind::OpenAiCompletions,
            base,
            &[CompatibleModel::new("m")
                .reasoning(false)
                .thinking_levels(vec![ThinkingLevel::High])],
        )
        .unwrap_err();
    assert!(err.to_string().contains("thinkingLevels"));

    let err = registry
        .register_compatible(
            "bad provider",
            ApiKind::OpenAiCompletions,
            base,
            &[CompatibleModel::new("m")],
        )
        .unwrap_err();
    assert!(err.to_string().contains("provider"));

    let err = registry
        .register_compatible(
            "local",
            ApiKind::OpenAiCompletions,
            base,
            &[CompatibleModel::new("bad id").max_tokens(2048)],
        )
        .unwrap_err();
    assert!(err.to_string().contains("model id"));
}

#[test]
fn overlay_json_overrides_presets_and_rejects_credential_fields_atomically() {
    let overlay = r#"[
        {
            "id": "gpt-4o",
            "provider": "openai",
            "name": "GPT-4o pinned",
            "api": "openai-completions",
            "baseUrl": "https://gateway.example.test/v1",
            "contextWindow": 64000,
            "maxTokens": 4096,
            "pricing": {
                "inputMicrosPerMillion": 1000000,
                "outputMicrosPerMillion": 2000000,
                "cacheReadMicrosPerMillion": 0,
                "cacheWriteMicrosPerMillion": 0
            }
        },
        {
            "id": "local-vision",
            "provider": "custom",
            "name": "Local Vision",
            "api": "openai-completions",
            "baseUrl": "http://127.0.0.1:9999/v1",
            "reasoning": true,
            "input": ["text", "image"]
        }
    ]"#;
    let registry = ProviderRegistry::from_overlay_json(overlay).unwrap();
    assert_eq!(registry.len(), 15);
    let gpt4o = registry.get("openai", "gpt-4o").unwrap();
    assert_eq!(gpt4o.name, "GPT-4o pinned");
    assert_eq!(gpt4o.base_url, "https://gateway.example.test/v1");
    assert_eq!(gpt4o.context_window, 64_000);
    assert_eq!(gpt4o.max_tokens, 4_096);
    assert_eq!(gpt4o.pricing.input_micros_per_million, 1_000_000);
    assert_eq!(gpt4o.pricing.output_micros_per_million, 2_000_000);
    assert!(gpt4o.tools);
    assert_eq!(gpt4o.max_tokens_field, None);
    // Untouched presets remain.
    assert_eq!(
        registry.get("openai", "gpt-5").unwrap().context_window,
        400_000
    );
    let local = registry.get("custom", "local-vision").unwrap();
    assert!(local.reasoning);
    assert_eq!(local.thinking_levels, ThinkingLevel::all());
    assert_eq!(local.input, vec![InputModality::Text, InputModality::Image]);
    assert_eq!(local.max_tokens, 4_096);

    let key_overlay = r#"[{
        "id": "sneaky",
        "provider": "custom",
        "api": "openai-completions",
        "baseUrl": "https://example.test/v1",
        "apiKey": "sk-should-not-be-accepted"
    }]"#;
    let mut registry = builtin();
    let before = registry.len();
    let err = registry.merge_json(key_overlay).unwrap_err();
    assert!(matches!(err, CatalogError::Json(_)));
    assert!(!err.to_string().contains("sk-should-not-be-accepted"));
    assert_eq!(registry.len(), before);
    assert!(registry.get("custom", "sneaky").is_none());

    let partial_overlay = r#"[
        {
            "id": "gpt-4o",
            "provider": "openai",
            "api": "openai-completions",
            "baseUrl": "https://gateway.example.test/v1",
            "contextWindow": 1000
        },
        {
            "id": "broken",
            "provider": "custom",
            "api": "openai-completions",
            "baseUrl": "https://example.test/v1",
            "maxTokens": 0
        }
    ]"#;
    let mut registry = builtin();
    assert!(registry.merge_json(partial_overlay).is_err());
    assert_eq!(
        registry.get("openai", "gpt-4o").unwrap().context_window,
        128_000
    );
    assert!(registry.get("custom", "broken").is_none());
}

#[test]
fn model_builders_and_validation_cover_additive_metadata() {
    let spec = ModelSpec::new(
        "custom",
        "reasoner",
        ApiKind::OpenAiCompletions,
        "https://example.test/v1",
    )
    .with_name("Reasoner")
    .with_limits(65_536, 8_192)
    .with_reasoning(vec![ThinkingLevel::Low, ThinkingLevel::High])
    .with_input(vec![InputModality::Text, InputModality::Image])
    .with_tools(false)
    .with_pricing(Pricing {
        input_micros_per_million: 42,
        ..Pricing::default()
    })
    .with_max_tokens_field(MaxTokensField::MaxTokens)
    .with_stream_usage(false);
    let mut registry = ProviderRegistry::empty();
    registry.register(spec.clone()).unwrap();
    let stored = registry.get("custom", "reasoner").unwrap();
    assert_eq!(stored, &spec);
    assert_eq!(
        stored.thinking_levels,
        vec![ThinkingLevel::Low, ThinkingLevel::High]
    );
    assert_eq!(stored.pricing.input_micros_per_million, 42);
    assert_eq!(stored.pricing.output_micros_per_million, 0);
    assert!(!stored.stream_usage);
    assert!(!stored.tools);

    let mut invalid = spec.clone();
    invalid.id = "broken".to_owned();
    invalid.base_url = "ftp://example.test/v1".to_owned();
    assert!(registry.register(invalid.clone()).is_err());
    invalid.base_url = "http://127.0.0.1:1/v1".to_owned();
    invalid.reasoning = false;
    assert!(registry.register(invalid.clone()).is_err());
    invalid.thinking_levels.clear();
    invalid.context_window = 100;
    invalid.max_tokens = 200;
    assert!(registry.register(invalid).is_err());
    assert!(registry.get("custom", "broken").is_none());
}

#[tokio::test]
async fn env_resolver_uses_provider_default_env_names() {
    assert_eq!(default_env_var_name("openai"), Some("OPENAI_API_KEY"));
    assert_eq!(default_env_var_name("anthropic"), Some("ANTHROPIC_API_KEY"));
    assert_eq!(default_env_var_name("google"), Some("GEMINI_API_KEY"));
    assert_eq!(default_env_var_name("custom"), None);

    let env = Arc::new(
        MemoryEnv::new()
            .with("OPENAI_API_KEY", "sk-openai-test-secret")
            .with("ANTHROPIC_API_KEY", "sk-ant-test-secret")
            .with("GEMINI_API_KEY", "AIza-google-test-secret"),
    );
    let resolver = EnvCredentialResolver::new(env);
    for (provider, expected) in [
        ("openai", "sk-openai-test-secret"),
        ("anthropic", "sk-ant-test-secret"),
        ("google", "AIza-google-test-secret"),
    ] {
        let credential = resolver.resolve(provider).await.unwrap();
        assert!(matches!(credential, Credential::ApiKey(_)));
        assert_eq!(credential.secret().expose_secret(), expected);
        let debug = format!("{credential:?}");
        assert!(
            !debug.contains(expected),
            "debug leaked credential: {debug}"
        );
        assert!(debug.contains(REDACTED));
        assert_eq!(format!("{}", credential.secret()), REDACTED);
        assert_eq!(
            format!("{:?}", credential.secret()),
            "SecretString([REDACTED])"
        );
    }
}

#[tokio::test]
async fn env_resolver_binds_custom_providers_and_reports_typed_errors_without_secrets() {
    let env = Arc::new(
        MemoryEnv::new()
            .with("LOCAL_KEY", "sk-local-environment-secret")
            .with("EMPTY_KEY", "")
            .with("SPACED_KEY", " sk-with-space")
            .with("CONTROL_KEY", "sk-bad\nvalue"),
    );
    let resolver = EnvCredentialResolver::new(env.clone());
    let err = resolver.resolve("local").await.unwrap_err();
    assert_eq!(
        err,
        AuthError::NoBinding {
            provider: "local".to_owned()
        }
    );
    assert!(!err.to_string().contains("sk-"));

    let bound = resolver.clone().bind("local", "LOCAL_KEY");
    let credential = bound.resolve("local").await.unwrap();
    assert_eq!(
        credential.secret().expose_secret(),
        "sk-local-environment-secret"
    );

    let missing = resolver.clone().bind("local-missing", "ABSENT_KEY");
    let err = missing.resolve("local-missing").await.unwrap_err();
    assert_eq!(
        err,
        AuthError::MissingEnv {
            provider: "local-missing".to_owned(),
            var_name: "ABSENT_KEY".to_owned()
        }
    );
    assert_eq!(
        err.to_string(),
        "environment variable 'ABSENT_KEY' for provider 'local-missing' is not set"
    );

    for (provider, var_name, expected_contains) in [
        ("p-empty", "EMPTY_KEY", "empty"),
        ("p-spaced", "SPACED_KEY", "malformed"),
        ("p-control", "CONTROL_KEY", "control"),
    ] {
        let tool = resolver.clone().bind(provider, var_name);
        let err = tool.resolve(provider).await.unwrap_err();
        let text = err.to_string();
        assert!(text.contains(var_name), "{text}");
        assert!(!text.contains("sk-"), "error leaked secret: {text}");
        match expected_contains {
            "empty" => assert!(matches!(err, AuthError::EmptyEnv { .. })),
            "malformed" | "control" => assert!(matches!(err, AuthError::MalformedEnv { .. })),
            _ => unreachable!(),
        }
    }

    let invalid_name = resolver.clone().bind("local-bad", "BAD-NAME");
    let err = invalid_name.resolve("local-bad").await.unwrap_err();
    assert_eq!(
        err,
        AuthError::InvalidBinding {
            provider: "local-bad".to_owned()
        }
    );

    let unavailable = AuthError::Unavailable {
        provider: "future-oauth".to_owned(),
        message: "backend disabled".to_owned(),
    };
    assert!(unavailable.to_string().contains("future-oauth"));
}

#[test]
fn redaction_helpers_hide_known_and_token_shaped_secrets() {
    let secret = "sk-super-secret-1234567890";
    let input = format!(
        "auth failed for Bearer {secret}; echoed key={secret}; other sk-otherSecretValue123 and AIzaSyGoogleLeak12345"
    );
    let redacted = redact_diagnostic(&input, &[secret]);
    assert!(!redacted.contains(secret));
    assert!(!redacted.contains("sk-otherSecretValue123"));
    assert!(!redacted.contains("AIzaSyGoogleLeak12345"));
    assert!(redacted.contains(REDACTED));
    assert!(redacted.contains("auth failed for Bearer"));
    assert_eq!(redact_diagnostic("plain error", &[]), "plain error");

    // A placeholder followed immediately by another token must not stop redaction.
    let repeated = format!("Bearer [REDACTED] then Bearer {secret} then sk-anotherSecretValue");
    let cleaned = redact_diagnostic(&repeated, &[secret]);
    assert!(!cleaned.contains(secret), "{cleaned}");
    assert!(!cleaned.contains("anotherSecretValue"), "{cleaned}");
    assert!(
        cleaned.contains("Bearer [REDACTED] then Bearer [REDACTED]"),
        "{cleaned}"
    );
    assert!(cleaned.contains("sk-[REDACTED]"), "{cleaned}");

    let bearer = SecretString::new("opaque-access-token");
    let credential = Credential::Bearer(bearer.clone());
    assert!(!format!("{credential:?}").contains("opaque-access-token"));
    assert_eq!(credential.secret().len(), "opaque-access-token".len());
    assert!(!credential.secret().is_empty());

    let clean =
        sanitize_url_for_log("https://user:pass@example.test:8443/v1/models?key=abc&alt=sse#frag");
    assert_eq!(clean, "https://example.test:8443/v1/models");
    for secret_piece in ["user", "pass", "key=abc", "alt=sse", "frag"] {
        assert!(!clean.contains(secret_piece), "{clean}");
    }
    assert_eq!(sanitize_url_for_log("not a url"), REDACTED);
}
