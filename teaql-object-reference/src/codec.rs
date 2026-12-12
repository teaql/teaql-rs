use std::{any::Any, sync::Arc};

use aes_gcm::{
    Aes256Gcm, KeyInit, Nonce,
    aead::{Aead, OsRng, Payload, rand_core::RngCore},
};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use teaql_runtime::{
    UserContext,
    object_reference::{
        ObjectReferenceBinding, ObjectReferenceCodec, ObjectReferenceError, ObjectReferenceIdentity,
    },
};

const KEY_ENV: &str = "TEAQL_SECURE_DOC_REF_KEY";
const PREFIX: &str = "tsr1.";
const TYPE_DOMAIN: &[u8] = b"teaql.secure-doc-ref.tsr1\0";

#[derive(Default)]
pub struct ObjectReferenceRuntimeBuilder {
    enabled: bool,
    custom: Option<Arc<dyn ObjectReferenceCodec>>,
}

impl ObjectReferenceRuntimeBuilder {
    pub fn enable_object_references(mut self) -> Self {
        self.enabled = true;
        self
    }

    pub fn object_reference_codec(mut self, codec: Arc<dyn ObjectReferenceCodec>) -> Self {
        self.custom = Some(codec);
        self
    }

    pub fn build(self) -> Result<ObjectReferenceRuntime, ObjectReferenceError> {
        let codec = match self.custom {
            Some(custom) => Some(custom),
            None if self.enabled => {
                Some(Arc::new(EnvironmentAesGcmObjectReferenceCodec::from_env()?)
                    as Arc<dyn ObjectReferenceCodec>)
            }
            None => None,
        };
        Ok(ObjectReferenceRuntime {
            binding: ObjectReferenceBinding(codec),
        })
    }
}

#[derive(Clone)]
pub struct ObjectReferenceRuntime {
    binding: ObjectReferenceBinding,
}

impl ObjectReferenceRuntime {
    pub fn bind_context(&self, mut context: UserContext) -> UserContext {
        context.insert_resource(self.binding.clone());
        context
    }
}

pub struct EnvironmentAesGcmObjectReferenceCodec {
    cipher: Aes256Gcm,
}

struct VerifiedIdentity {
    id: i64,
    version: i64,
}

impl ObjectReferenceIdentity for VerifiedIdentity {
    fn id(&self) -> i64 {
        self.id
    }
    fn version(&self) -> i64 {
        self.version
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl EnvironmentAesGcmObjectReferenceCodec {
    pub fn from_env() -> Result<Self, ObjectReferenceError> {
        let encoded = std::env::var(KEY_ENV).map_err(|_| ObjectReferenceError::Configuration)?;
        Self::from_encoded_key(&encoded)
    }

    fn from_encoded_key(encoded: &str) -> Result<Self, ObjectReferenceError> {
        if encoded.len() != 44 {
            return Err(ObjectReferenceError::Configuration);
        }
        let key = STANDARD
            .decode(encoded)
            .map_err(|_| ObjectReferenceError::Configuration)?;
        if key.len() != 32 || STANDARD.encode(&key) != encoded {
            return Err(ObjectReferenceError::Configuration);
        }
        let cipher =
            Aes256Gcm::new_from_slice(&key).map_err(|_| ObjectReferenceError::Configuration)?;
        Ok(Self { cipher })
    }

    fn seal(
        &self,
        object_type: &str,
        identity: &dyn ObjectReferenceIdentity,
        nonce: &[u8; 12],
    ) -> Result<String, ObjectReferenceError> {
        if object_type.is_empty() {
            return Err(ObjectReferenceError::ProtectFailed);
        }
        let mut plain = [0u8; 16];
        plain[..8].copy_from_slice(&identity.id().to_be_bytes());
        plain[8..].copy_from_slice(&identity.version().to_be_bytes());
        let aad = [TYPE_DOMAIN, object_type.as_bytes()].concat();
        let ciphertext = self
            .cipher
            .encrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: &plain,
                    aad: &aad,
                },
            )
            .map_err(|_| ObjectReferenceError::ProtectFailed)?;
        let mut wire = [0u8; 44];
        wire[..12].copy_from_slice(nonce);
        wire[12..].copy_from_slice(&ciphertext);
        Ok(format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(wire)))
    }
}

impl ObjectReferenceCodec for EnvironmentAesGcmObjectReferenceCodec {
    fn protect(
        &self,
        _ctx: &UserContext,
        object_type: &str,
        identity: &dyn ObjectReferenceIdentity,
    ) -> Result<String, ObjectReferenceError> {
        let mut nonce = [0; 12];
        OsRng
            .try_fill_bytes(&mut nonce)
            .map_err(|_| ObjectReferenceError::ProtectFailed)?;
        self.seal(object_type, identity, &nonce)
    }

    fn restore(
        &self,
        _ctx: &UserContext,
        secure_doc_ref: &str,
        expected_object_type: &str,
    ) -> Result<Box<dyn ObjectReferenceIdentity>, ObjectReferenceError> {
        if expected_object_type.is_empty() || secure_doc_ref.len() != 64 {
            return Err(ObjectReferenceError::Invalid);
        }
        let body = secure_doc_ref
            .strip_prefix(PREFIX)
            .ok_or(ObjectReferenceError::Invalid)?;
        let wire = URL_SAFE_NO_PAD
            .decode(body)
            .map_err(|_| ObjectReferenceError::Invalid)?;
        if wire.len() != 44 || URL_SAFE_NO_PAD.encode(&wire) != body {
            return Err(ObjectReferenceError::Invalid);
        }
        let aad = [TYPE_DOMAIN, expected_object_type.as_bytes()].concat();
        let plain = self
            .cipher
            .decrypt(
                Nonce::from_slice(&wire[..12]),
                Payload {
                    msg: &wire[12..],
                    aad: &aad,
                },
            )
            .map_err(|_| ObjectReferenceError::Invalid)?;
        let (id, version) = plain.split_at(8);
        Ok(Box::new(VerifiedIdentity {
            id: i64::from_be_bytes(id.try_into().map_err(|_| ObjectReferenceError::Invalid)?),
            version: i64::from_be_bytes(
                version
                    .try_into()
                    .map_err(|_| ObjectReferenceError::Invalid)?,
            ),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
    const VECTOR: &str = "tsr1.8PHy8_T19vf4-fr76QZDAHw60nTgCAhlcbWdSWjcDqGnUXUWqz3eO19VtUE";

    #[test]
    fn cross_language_vector_and_repeated_random_issuance() {
        let ctx = UserContext::new();
        let codec = EnvironmentAesGcmObjectReferenceCodec::from_encoded_key(TEST_KEY).unwrap();
        let identity = VerifiedIdentity {
            id: i64::MIN,
            version: i64::MAX,
        };
        let nonce = std::array::from_fn(|i| 0xf0 + i as u8);
        assert_eq!(codec.seal("order_item", &identity, &nonce).unwrap(), VECTOR);
        let restored = codec.restore(&ctx, VECTOR, "order_item").unwrap();
        assert_eq!(
            (restored.id(), restored.version()),
            (identity.id, identity.version)
        );

        let first = codec.protect(&ctx, "order_item", &identity).unwrap();
        let second = codec.protect(&ctx, "order_item", &identity).unwrap();
        assert_ne!(first, second);
        assert_eq!(first.len(), 64);
        assert_eq!(
            codec.restore(&ctx, &first, "order_item").unwrap().id(),
            i64::MIN
        );
    }

    #[test]
    fn rejects_noncanonical_config_and_invalid_references() {
        for bad_key in [
            "",
            "password",
            TEST_KEY.trim_end_matches('='),
            &TEST_KEY.replace("Hh8=", "Hh9="),
        ] {
            assert!(matches!(
                EnvironmentAesGcmObjectReferenceCodec::from_encoded_key(bad_key),
                Err(ObjectReferenceError::Configuration)
            ));
        }
        let codec = EnvironmentAesGcmObjectReferenceCodec::from_encoded_key(TEST_KEY).unwrap();
        let ctx = UserContext::new();
        for bad in [
            VECTOR.replacen("tsr1.", "tqr1.", 1),
            VECTOR[..63].to_owned(),
            format!("{VECTOR}="),
            VECTOR.replace("tUE", "tUF"),
            VECTOR.replace("8PHy", "9PHy"),
            VECTOR.replace("6QZD", "7QZD"),
            VECTOR.replace("19Vt", "09Vt"),
        ] {
            assert!(matches!(
                codec.restore(&ctx, &bad, "order_item"),
                Err(ObjectReferenceError::Invalid)
            ));
        }
        assert!(matches!(
            codec.restore(&ctx, VECTOR, "OrderItem"),
            Err(ObjectReferenceError::Invalid)
        ));
        let other =
            EnvironmentAesGcmObjectReferenceCodec::from_encoded_key(&STANDARD.encode([3u8; 32]))
                .unwrap();
        assert!(matches!(
            other.restore(&ctx, VECTOR, "order_item"),
            Err(ObjectReferenceError::Invalid)
        ));
    }

    #[test]
    fn custom_codec_receives_and_returns_extended_identity() {
        struct Custom;
        impl ObjectReferenceCodec for Custom {
            fn protect(
                &self,
                ctx: &UserContext,
                _: &str,
                identity: &dyn ObjectReferenceIdentity,
            ) -> Result<String, ObjectReferenceError> {
                assert!(ctx.get_resource::<String>().is_some());
                assert!(identity.as_any().is::<VerifiedIdentity>());
                Ok("custom/opaque".to_owned())
            }
            fn restore(
                &self,
                ctx: &UserContext,
                reference: &str,
                _: &str,
            ) -> Result<Box<dyn ObjectReferenceIdentity>, ObjectReferenceError> {
                assert!(ctx.get_resource::<String>().is_some());
                if reference != "custom/opaque" {
                    return Err(ObjectReferenceError::RestoreFailed);
                }
                Ok(Box::new(VerifiedIdentity { id: 1, version: -1 }))
            }
        }
        let codec: Arc<dyn ObjectReferenceCodec> = Arc::new(Custom);
        let runtime = ObjectReferenceRuntimeBuilder::default()
            .object_reference_codec(codec.clone())
            .enable_object_references()
            .build()
            .unwrap();
        let identity = VerifiedIdentity { id: 1, version: -1 };
        for _ in 0..2 {
            let mut ctx = runtime.bind_context(UserContext::new());
            ctx.insert_resource(String::from("server context"));
            assert!(std::ptr::addr_eq(
                ctx.object_reference_codec().unwrap(),
                codec.as_ref()
            ));
            let reference = ctx
                .protect_object_reference("order_item", &identity)
                .unwrap();
            let restored = ctx
                .restore_object_reference(&reference, "order_item")
                .unwrap();
            assert!(restored.as_any().is::<VerifiedIdentity>());
            assert!(matches!(
                ctx.restore_object_reference("other", "order_item"),
                Err(ObjectReferenceError::RestoreFailed)
            ));
        }
        let plain = ObjectReferenceRuntimeBuilder::default()
            .build()
            .unwrap()
            .bind_context(UserContext::new());
        assert_eq!(
            plain.protect_object_reference("order_item", &identity),
            Err(ObjectReferenceError::Unavailable)
        );
    }
}
