use base64::{engine::general_purpose::STANDARD, Engine};
use futures_util::{Stream, StreamExt};
use indexmap::IndexMap;
use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch, Mutex as AsyncMutex};
use uuid::Uuid;

use super::{valid_key, SpeechError};

/// Matches JS `encodeURIComponent`: leaves A-Z, a-z, 0-9, and `- _ . ! ~ * ' ( )` unencoded.
const ENCODE_URI_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'!')
    .remove(b'~')
    .remove(b'*')
    .remove(b'\'')
    .remove(b'(')
    .remove(b')');

pub(crate) const SPEECH_SYNTHESIS_MAX_TEXT: usize = 32_000;
pub(crate) const WORD_TIMING_MODEL_ID: &str = "word-timing";
const WORD_TIMING_MODEL_SIZE: u64 = 205_171_744;
const CLOUD_SYNTHESIS_TEXT_LIMIT: usize = 1_000;
const MAX_SYNTHESIS_BYTES: usize = 32 * 1024 * 1024;
pub(crate) const MAX_SYNTHESIS_JOBS: usize = 64;
const MAX_SAFE_INT: u64 = (1u64 << 53) - 1;
// Upper bound on raw NDJSON bytes buffered before a newline (covers base64 audio + alignment JSON).
const MAX_NDJSON_LINE_BYTES: usize = MAX_SYNTHESIS_BYTES * 2;
const MAX_CATALOG_BYTES: usize = 1024 * 1024;
const LINK_SEARCH_DEPTH: usize = 5;
const LINK_SEARCH_ENTRIES: usize = 5_000;
const MP3_SAMPLE_RATES: &[u32] = &[8000, 11025, 12000, 16000, 22050, 24000, 32000, 44100, 48000];
const ELEVENLABS_DEFAULT_MODEL: &str = "eleven_multilingual_v2";
const ELEVENLABS_DEFAULT_VOICE: &str = "JBFqnCBsd6RMkjVDRZzb";
const OPENROUTER_DEFAULT_SYNTHESIS_MODEL: &str = "qwen/qwen-audio-3.0-tts-flash";
const XAI_DEFAULT_VOICE: &str = "eve";
const XAI_SPEECH_RATE: u32 = 24_000;
const READ_ALOUD_LEVEL_INTERVAL_MS: f64 = 50.0;
const READ_ALOUD_LEVEL_GAIN: f64 = 8.0;
const MP3_ENCODER_DELAY_SAMPLES: f64 = 1105.0;

const UNREAD_GRACE: Duration = Duration::from_secs(30);
const RECONNECT_GRACE: Duration = Duration::from_secs(5);
const FINISHED_RETENTION: Duration = Duration::from_secs(120);
const TIMINGS_WAIT: Duration = Duration::from_secs(10);
const SYNTHESIS_STALL_TIMEOUT: Duration = Duration::from_secs(30);
const SYNTHESIS_PIECE_TIMEOUT: Duration = Duration::from_secs(120);

pub(crate) fn synthesis_provider(s: &str) -> Result<&'static str, SpeechError> {
    match s {
        "xai" => Ok("xai"),
        "openrouter" => Ok("openrouter"),
        "elevenlabs" => Ok("elevenlabs"),
        "local" => Ok("local"),
        _ => Err(SpeechError::Invalid("invalid_command")),
    }
}

pub(crate) fn synthesis_error_message(provider: &str, reason: &str) -> String {
    let name = match provider {
        "local" => "Local model",
        "xai" => "Grok TTS",
        "openrouter" => "OpenRouter",
        "elevenlabs" => "ElevenLabs",
        other => other,
    };
    match reason {
        "missing-key" => format!("Add your {name} API key in Settings → Voice."),
        "unreadable-key" => format!(
            "Unlock the API key vault on the selected environment. No text was sent to {name}."
        ),
        "key-changed" => format!("The {name} API key changed. Start reading again."),
        "rejected-key" => {
            format!("{name} rejected the API key. Check its permissions and billing.")
        }
        "rate-limit" => format!("{name} reached a usage limit. Try again later."),
        "model-unavailable" => {
            format!("Choose an available {name} speech model in Settings → Voice.")
        }
        "missing-model" => "Download a local speech model in Settings → Voice.".to_owned(),
        _ => format!("{name} could not generate speech. Try again later."),
    }
}

fn synthesis_http_reason(status: u16) -> &'static str {
    match status {
        401 | 403 => "rejected-key",
        429 => "rate-limit",
        _ => "unavailable",
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SynthesisRequest {
    pub(crate) text: String,
    pub(crate) model: String,
    pub(crate) voice: String,
    pub(crate) speed: f64,
    pub(crate) language: String,
    pub(crate) from: Option<usize>,
}

pub(crate) fn parse_synthesis_request(input: &Value) -> Result<SynthesisRequest, SpeechError> {
    let invalid = || SpeechError::Invalid("invalid_command");
    let obj = input.as_object().ok_or_else(invalid)?;
    let text = obj
        .get("text")
        .and_then(Value::as_str)
        .filter(|s| {
            let len = s.encode_utf16().count();
            (1..=SPEECH_SYNTHESIS_MAX_TEXT).contains(&len)
        })
        .ok_or_else(invalid)?
        .to_owned();
    let model = obj
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| s.encode_utf16().count() <= 160)
        .ok_or_else(invalid)?
        .to_owned();
    let voice = obj
        .get("voice")
        .and_then(Value::as_str)
        .filter(|s| s.encode_utf16().count() <= 160)
        .ok_or_else(invalid)?
        .to_owned();
    let speed = obj
        .get("speed")
        .and_then(Value::as_f64)
        .filter(|v| v.is_finite() && (0.7..=1.5).contains(v))
        .ok_or_else(invalid)?;
    let language = obj
        .get("language")
        .and_then(Value::as_str)
        .filter(|s| (2..=16).contains(&s.encode_utf16().count()))
        .ok_or_else(invalid)?
        .to_owned();
    let from = match obj.get("from") {
        None => None,
        Some(v) => Some(parse_non_negative_int(v).ok_or_else(invalid)?),
    };
    Ok(SynthesisRequest {
        text,
        model,
        voice,
        speed,
        language,
        from,
    })
}

pub(crate) fn parse_non_negative_int(value: &Value) -> Option<usize> {
    if let Some(n) = value.as_u64() {
        if n <= MAX_SAFE_INT {
            return usize::try_from(n).ok();
        }
        return None;
    }
    if let Some(n) = value.as_f64() {
        if n.is_finite() && n >= 0.0 && n.fract() == 0.0 && n <= MAX_SAFE_INT as f64 {
            return usize::try_from(n as u64).ok();
        }
    }
    None
}

pub(crate) fn parse_timings_request(
    input: &Value,
) -> Result<(String, usize, Option<usize>), SpeechError> {
    let invalid = || SpeechError::Invalid("invalid_command");
    let obj = input.as_object().ok_or_else(invalid)?;
    let token = obj
        .get("token")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?
        .to_owned();
    let after = obj
        .get("after")
        .and_then(parse_non_negative_int)
        .ok_or_else(invalid)?;
    let levels_after = match obj.get("levelsAfter") {
        None => None,
        Some(v) => Some(parse_non_negative_int(v).ok_or_else(invalid)?),
    };
    Ok((token, after, levels_after))
}

pub(crate) fn speak_math(input: &Value) -> Result<Value, SpeechError> {
    let invalid = || SpeechError::Invalid("invalid_command");
    let obj = input.as_object().ok_or_else(invalid)?;
    let language = obj
        .get("language")
        .and_then(Value::as_str)
        .ok_or_else(invalid)?;
    if !(2..=16).contains(&language.encode_utf16().count()) {
        return Err(invalid());
    }
    let formulas = obj
        .get("formulas")
        .and_then(Value::as_array)
        .filter(|arr| arr.len() <= 1_000)
        .ok_or_else(invalid)?;
    for entry in formulas {
        let entry = entry.as_object().ok_or_else(invalid)?;
        let tex = entry
            .get("tex")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?;
        if tex.encode_utf16().count() > SPEECH_SYNTHESIS_MAX_TEXT {
            return Err(invalid());
        }
        if !entry.get("display").is_some_and(Value::is_boolean) {
            return Err(invalid());
        }
    }
    // Without Speech Rule Engine on disk, the reference degrades gracefully to `null` per formula
    // so clients read each formula as its TeX source.
    Ok(json!({ "words": vec![Value::Null; formulas.len()] }))
}

struct LocalSynthesisModelDef {
    id: &'static str,
    name: &'static str,
    description: &'static str,
    size: u64,
    filename_hint: &'static str,
    recommended: bool,
    applies_speed: bool,
    voices: &'static [&'static str],
    voice_names: &'static [(&'static str, &'static str)],
    languages: &'static [&'static str],
}

const CLIP_VOICE_IDS: &[&str] = &["female-1", "male-1", "female-2", "male-2"];
const CLIP_VOICE_NAMES: &[(&str, &str)] = &[
    ("female-1", "Female 1"),
    ("male-1", "Male 1"),
    ("female-2", "Female 2"),
    ("male-2", "Male 2"),
];
const POCKET_VOICES: &[&str] = &[
    "Alba", "Anna", "Eve", "Jane", "Charles", "George", "Michael", "Paul",
];
const KOKORO_VOICES: &[&str] = &[
    "af_heart",
    "af_alloy",
    "af_aoede",
    "af_bella",
    "af_jessica",
    "af_kore",
    "af_nicole",
    "af_nova",
    "af_river",
    "af_sarah",
    "af_sky",
    "am_adam",
    "am_echo",
    "am_eric",
    "am_fenrir",
    "am_liam",
    "am_michael",
    "am_onyx",
    "am_puck",
    "am_santa",
    "bf_alice",
    "bf_emma",
    "bf_isabella",
    "bf_lily",
    "bm_daniel",
    "bm_fable",
    "bm_george",
    "bm_lewis",
    "ef_dora",
    "em_alex",
    "em_santa",
    "ff_siwis",
    "hf_alpha",
    "hf_beta",
    "hm_omega",
    "hm_psi",
    "if_sara",
    "im_nicola",
    "pf_dora",
    "pm_alex",
    "pm_santa",
];
const KALE_VOICES: &[&str] = &[
    "kenzie", "simone", "amy", "frankie", "darlene", "owen", "toby", "jack", "earl", "magnus",
];
const KALE_VOICE_NAMES: &[(&str, &str)] = &[
    ("kenzie", "Kenzie"),
    ("simone", "Simone"),
    ("amy", "Amy"),
    ("frankie", "Frankie"),
    ("darlene", "Darlene"),
    ("owen", "Owen"),
    ("toby", "Toby"),
    ("jack", "Jack"),
    ("earl", "Earl"),
    ("magnus", "Magnus"),
];

// Full 123 voices from v0.1.15 `LocalSpeechSynthesis.ts:176-303`.
const KITTEN_2_VOICES: &[&str] = &[
    "Bella",
    "Jasper",
    "Luna",
    "Bruno",
    "Rosie",
    "Hugo",
    "Kiki",
    "Leo",
    "Matthew",
    "Elliot",
    "Willow",
    "Dolores",
    "Victor",
    "Dante",
    "Alfred",
    "Saoirse",
    "Claire",
    "Raven",
    "Marcus",
    "Herbert",
    "Diana",
    "Laurence",
    "Maeve",
    "Walter",
    "Edith",
    "Miles",
    "Grace",
    "Reginald",
    "Iris",
    "Frank",
    "Serena",
    "Julian",
    "Eleanor",
    "Otis",
    "Vincent",
    "Martha",
    "Sable",
    "Victoria",
    "Arabic",
    "Chinese",
    "French",
    "German",
    "Hindi",
    "Italian",
    "Portuguese",
    "Russian",
    "Spanish",
    "AirportAnnouncer",
    "ArabicChildSchool",
    "ArabicFalconer",
    "ArabicMother",
    "ArabicNews",
    "AudiobookNarratorFemale",
    "BoredTeenager",
    "CalmHostageNegotiator",
    "ChineseKidSpringFestival",
    "ChineseLivestreamSeller",
    "ChineseNewsCctv",
    "ChineseXianxiaMaster",
    "DutchBaker",
    "DutchGrandpaStory",
    "DutchWeatherPresenter",
    "FairytaleNarratorWhimsical",
    "FrenchDocumentary",
    "FrenchGrandmereRecette",
    "FrenchTeacher",
    "FrenchWaiter",
    "GermanKidBirthday",
    "GermanKneipe",
    "GermanProfessor",
    "GermanTrainAnnouncement",
    "GrandmaBedtimeStory",
    "GriefEulogy",
    "HindiBollywoodDrama",
    "HindiCollegeFriends",
    "HindiDadiKahani",
    "HindiYogaTeacher",
    "IndonesianNewsAnchor",
    "IndonesianTourGuide",
    "ItalianChildSchool",
    "ItalianFashionDesigner",
    "ItalianFootballFan",
    "ItalianGondolier",
    "ItalianNonnaKitchen",
    "ItalianOperaTenor",
    "JapaneseAnimeHeroine",
    "JapaneseGrandma",
    "JapaneseSalarymanApology",
    "JapaneseTrainConductor",
    "KoreanGrandpaAdvice",
    "KoreanKdramaConfession",
    "KoreanNewsAnchor",
    "LittleGirlExplaining",
    "NervousFirstDate",
    "NewsAnchorFemale",
    "PilotCabinAnnouncement",
    "PolishBabciaPierogi",
    "PolishMountainGuide",
    "PolishNewsAnchor",
    "PolishPoetryStudent",
    "PortugueseBeach",
    "PortugueseBusiness",
    "PortugueseFado",
    "PortugueseGrandpaFarm",
    "PortugueseKidFutebol",
    "PortugueseNewsAnchor",
    "RussianBabushka",
    "RussianFairyTale",
    "RussianHockeyCheer",
    "RussianLiteratureTeacher",
    "RussianSpaceControl",
    "RussianTaxiDriver",
    "SarcasticCoworker",
    "SchoolboyPresentation",
    "SpanishAbuela",
    "SpanishBreakupSad",
    "SpanishChildCuento",
    "SpanishNews",
    "SpanishTango",
    "TurkishFisherman",
    "TurkishGrandmaCooking",
    "TurkishNewsAnchor",
    "WeatherPresenterCheerful",
];

/// Splits camelCase identifiers (e.g. `AirportAnnouncer` -> `Airport Announcer`),
/// matching `id.replaceAll(/(?<=[a-z])(?=[A-Z])/g, " ")`.
fn split_camel_case_name(id: &str) -> Option<String> {
    let mut out = String::with_capacity(id.len() + 4);
    let mut prev_lower = false;
    let mut changed = false;
    for ch in id.chars() {
        if prev_lower && ch.is_ascii_uppercase() {
            out.push(' ');
            changed = true;
        }
        out.push(ch);
        prev_lower = ch.is_ascii_lowercase();
    }
    changed.then_some(out)
}

const LOCAL_SYNTHESIS_MODELS: &[LocalSynthesisModelDef] = &[
    LocalSynthesisModelDef {
        id: "kokoro-82m",
        name: "Kokoro",
        description: "Natural voices, most of them English.",
        size: 189_550_976,
        filename_hint: "kokoro-82m",
        recommended: true,
        applies_speed: true,
        voices: KOKORO_VOICES,
        voice_names: &[],
        languages: &["en", "es", "fr", "hi", "it", "pt"],
    },
    LocalSynthesisModelDef {
        id: "qwen3-tts-1.7b",
        name: "Qwen3-TTS 1.7B",
        description: "The most natural voices, and the most accurate. Needs a GPU and about 7 GB of memory.",
        size: 2_817_055_200,
        filename_hint: "qwen3-tts-12hz-1.7b-customvoice",
        recommended: true,
        applies_speed: false,
        voices: &[
            "Ryan", "Aiden", "Vivian", "Serena", "Uncle_Fu", "Dylan", "Eric", "Ono_Anna", "Sohee",
        ],
        voice_names: &[("Uncle_Fu", "Uncle Fu"), ("Ono_Anna", "Ono Anna")],
        languages: &["en", "zh", "ja", "ko", "de", "fr", "ru", "pt", "es", "it"],
    },
    LocalSynthesisModelDef {
        id: "supertonic-3",
        name: "Supertonic 3",
        description: "Fastest with a GPU.",
        size: 312_785_732,
        filename_hint: "supertonic-3",
        recommended: false,
        applies_speed: true,
        voices: &["F1", "F2", "F3", "F4", "F5", "M1", "M2", "M3", "M4", "M5"],
        voice_names: &[],
        languages: &[
            "en", "ko", "ja", "ar", "bg", "cs", "da", "de", "el", "es", "et", "fi", "fr", "hi",
            "hr", "hu", "id", "it", "lt", "lv", "nl", "pl", "pt", "ro", "ru", "sk", "sl", "sv",
            "tr", "uk", "vi",
        ],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-english",
        name: "Pocket TTS English",
        description: "Small, and fast without a GPU.",
        size: 182_486_016,
        filename_hint: "pocket-tts-english",
        recommended: false,
        applies_speed: false,
        voices: POCKET_VOICES,
        voice_names: &[],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-french",
        name: "Pocket TTS Français",
        description: "Small, and fast without a GPU.",
        size: 181_511_224,
        filename_hint: "pocket-tts-french",
        recommended: false,
        applies_speed: false,
        voices: POCKET_VOICES,
        voice_names: &[],
        languages: &["fr"],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-german",
        name: "Pocket TTS Deutsch",
        description: "Small, and fast without a GPU.",
        size: 182_486_496,
        filename_hint: "pocket-tts-german",
        recommended: false,
        applies_speed: false,
        voices: POCKET_VOICES,
        voice_names: &[],
        languages: &["de"],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-italian",
        name: "Pocket TTS Italiano",
        description: "Small, and fast without a GPU.",
        size: 182_486_752,
        filename_hint: "pocket-tts-italian",
        recommended: false,
        applies_speed: false,
        voices: POCKET_VOICES,
        voice_names: &[],
        languages: &["it"],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-portuguese",
        name: "Pocket TTS Português",
        description: "Small, and fast without a GPU.",
        size: 182_487_680,
        filename_hint: "pocket-tts-portuguese",
        recommended: false,
        applies_speed: false,
        voices: POCKET_VOICES,
        voice_names: &[],
        languages: &["pt"],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-spanish",
        name: "Pocket TTS Español",
        description: "Small, and fast without a GPU.",
        size: 182_487_552,
        filename_hint: "pocket-tts-spanish",
        recommended: false,
        applies_speed: false,
        voices: POCKET_VOICES,
        voice_names: &[],
        languages: &["es"],
    },
    LocalSynthesisModelDef {
        id: "m5-tts-50m",
        name: "M5-TTS",
        description: "One voice, made for Chinese. Smaller than Qwen3-TTS.",
        size: 938_645_536,
        filename_hint: "m5-tts-50m",
        recommended: false,
        applies_speed: false,
        voices: &["1"],
        voice_names: &[],
        languages: &["zh", "en", "de", "fr", "ja", "ko"],
    },
    LocalSynthesisModelDef {
        id: "qwen3-tts-0.6b",
        name: "Qwen3-TTS 0.6B",
        description: "Natural recorded voices, smaller and faster than Qwen3-TTS 1.7B. Needs a GPU.",
        size: 1_992_796_280,
        filename_hint: "qwen3-tts-12hz-0.6b-base",
        recommended: true,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["en", "zh", "ja", "ko", "de", "fr", "ru", "pt", "es", "it"],
    },
    LocalSynthesisModelDef {
        id: "piper-lessac",
        name: "Piper",
        description: "One English voice. Tiny, and fast on any computer.",
        size: 62_662_016,
        filename_hint: "piper-en-us-lessac",
        recommended: false,
        applies_speed: true,
        voices: &["lessac"],
        voice_names: &[("lessac", "Lessac")],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "inflect-micro-v2",
        name: "Inflect Micro",
        description: "One English voice. Tiny, and fast on any computer.",
        size: 72_082_592,
        filename_hint: "inflect-micro-v2",
        recommended: false,
        applies_speed: true,
        voices: &["default"],
        voice_names: &[("default", "Default")],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "kitten-tts-mini",
        name: "Kitten TTS Mini",
        description: "Eight English voices. Small, and fast without a GPU.",
        size: 302_167_648,
        filename_hint: "kitten-tts-mini",
        recommended: false,
        applies_speed: true,
        voices: &[
            "Bella", "Jasper", "Luna", "Bruno", "Rosie", "Hugo", "Kiki", "Leo",
        ],
        voice_names: &[],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "pocket-tts-small",
        name: "Pocket TTS Small",
        description: "One English voice. The smallest model, and fast on any computer.",
        size: 115_973_528,
        filename_hint: "english-18m-refl",
        recommended: false,
        applies_speed: false,
        voices: &["Alba"],
        voice_names: &[],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "neutts-2e",
        name: "NeuTTS 2E",
        description: "Nine English voices.",
        size: 3_016_181_288,
        filename_hint: "neutts-2e",
        recommended: false,
        applies_speed: false,
        voices: &[
            "emily", "dave", "greta", "jo", "juliette", "mateo", "paul", "sophie", "steven",
        ],
        voice_names: &[
            ("emily", "Emily"),
            ("dave", "Dave"),
            ("greta", "Greta"),
            ("jo", "Jo"),
            ("juliette", "Juliette"),
            ("mateo", "Mateo"),
            ("paul", "Paul"),
            ("sophie", "Sophie"),
            ("steven", "Steven"),
        ],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "chatterbox-turbo",
        name: "Chatterbox Turbo",
        description: "One English voice.",
        size: 699_102_368,
        filename_hint: "chatterbox-turbo",
        recommended: false,
        applies_speed: false,
        voices: &["default"],
        voice_names: &[("default", "Default")],
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "kitten-tts-2",
        name: "Kitten TTS 2",
        description: "Over 100 voices in 16 languages; each voice speaks its own.",
        size: 2_638_763_488,
        filename_hint: "kitten-tts2",
        recommended: false,
        applies_speed: false,
        voices: KITTEN_2_VOICES,
        voice_names: &[],
        languages: &[
            "en", "ar", "zh", "fr", "de", "hi", "it", "pt", "ru", "es", "nl", "id", "ja", "ko",
            "pl", "tr",
        ],
    },
    LocalSynthesisModelDef {
        id: "voxtral-4b",
        name: "Voxtral 4B",
        description: "20 voices in 9 languages. Needs a GPU. For non-commercial use only.",
        size: 4_722_918_208,
        filename_hint: "voxtral-4b-tts",
        recommended: false,
        applies_speed: false,
        voices: &[
            "casual_female",
            "casual_male",
            "cheerful_female",
            "neutral_female",
            "neutral_male",
            "fr_female",
            "fr_male",
            "es_female",
            "es_male",
            "de_female",
            "de_male",
            "it_female",
            "it_male",
            "pt_female",
            "pt_male",
            "nl_female",
            "nl_male",
            "ar_male",
            "hi_female",
            "hi_male",
        ],
        voice_names: &[
            ("casual_female", "Casual female"),
            ("casual_male", "Casual male"),
            ("cheerful_female", "Cheerful female"),
            ("neutral_female", "Neutral female"),
            ("neutral_male", "Neutral male"),
            ("fr_female", "FR female"),
            ("fr_male", "FR male"),
            ("es_female", "ES female"),
            ("es_male", "ES male"),
            ("de_female", "DE female"),
            ("de_male", "DE male"),
            ("it_female", "IT female"),
            ("it_male", "IT male"),
            ("pt_female", "PT female"),
            ("pt_male", "PT male"),
            ("nl_female", "NL female"),
            ("nl_male", "NL male"),
            ("ar_male", "AR male"),
            ("hi_female", "HI female"),
            ("hi_male", "HI male"),
        ],
        languages: &["en", "fr", "es", "de", "it", "pt", "nl", "ar", "hi"],
    },
    LocalSynthesisModelDef {
        id: "kugelaudio-0",
        name: "KugelAudio",
        description: "Four voices in 23 languages. Needs a GPU.",
        size: 5_732_997_442,
        filename_hint: "kugelaudio-0",
        recommended: false,
        applies_speed: false,
        voices: &["default", "clear", "english_female", "english_male"],
        voice_names: &[
            ("default", "Default"),
            ("clear", "Clear"),
            ("english_female", "English female"),
            ("english_male", "English male"),
        ],
        languages: &[
            "en", "de", "fr", "es", "it", "pt", "nl", "pl", "ru", "uk", "cs", "ro", "hu", "sv",
            "da", "fi", "no", "el", "bg", "sk", "hr", "sr", "tr",
        ],
    },
    LocalSynthesisModelDef {
        id: "magpie-tts",
        name: "Magpie TTS",
        description: "Three voices in 11 languages. Slow; needs a fast GPU.",
        size: 1_562_142_912,
        filename_hint: "magpie-tts",
        recommended: false,
        applies_speed: false,
        voices: &["Sofia", "Jason", "0"],
        voice_names: &[("0", "Default")],
        languages: &[
            "en", "de", "es", "fr", "it", "pt", "zh", "hi", "ko", "vi", "ar",
        ],
    },
    LocalSynthesisModelDef {
        id: "plapre-3",
        name: "Plapre 3",
        description: "Five Danish voices.",
        size: 1_145_069_888,
        filename_hint: "plapre-3",
        recommended: false,
        applies_speed: false,
        voices: &["tor", "ida", "liv", "ask", "kaj"],
        voice_names: &[
            ("tor", "Tor"),
            ("ida", "Ida"),
            ("liv", "Liv"),
            ("ask", "Ask"),
            ("kaj", "Kaj"),
        ],
        languages: &["da"],
    },
    LocalSynthesisModelDef {
        id: "qwen3-tts-1.7b-base",
        name: "Qwen3-TTS 1.7B Base",
        description: "Qwen3-TTS 1.7B, reading in recorded voices. Needs a GPU.",
        size: 2_696_764_792,
        filename_hint: "qwen3-tts-12hz-1.7b-base",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["en", "zh", "ja", "ko", "de", "fr", "ru", "pt", "es", "it"],
    },
    LocalSynthesisModelDef {
        id: "cosyvoice-3",
        name: "CosyVoice 3",
        description: "Recorded voices in 9 languages. Needs a GPU.",
        size: 2_259_236_888,
        filename_hint: "cosyvoice3",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["zh", "en", "ja", "ko", "de", "es", "fr", "it", "ru"],
    },
    LocalSynthesisModelDef {
        id: "moss-tts-nano",
        name: "MOSS-TTS Nano",
        description: "Recorded voices, for Chinese and English. Small and fast.",
        size: 194_921_880,
        filename_hint: "moss-tts-nano",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["zh", "en"],
    },
    LocalSynthesisModelDef {
        id: "voxcpm-0.5b",
        name: "VoxCPM 0.5B",
        description: "Recorded voices, for Chinese and English.",
        size: 849_467_320,
        filename_hint: "voxcpm-0.5b",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["zh", "en"],
    },
    LocalSynthesisModelDef {
        id: "voxcpm-2",
        name: "VoxCPM 2",
        description: "Recorded voices, for Chinese and English. Needs a GPU.",
        size: 2_956_586_040,
        filename_hint: "voxcpm2",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["zh", "en"],
    },
    LocalSynthesisModelDef {
        id: "chatterbox",
        name: "Chatterbox",
        description: "Recorded voices in 19 languages. Slow; needs a fast GPU.",
        size: 2_089_977_756,
        filename_hint: "chatterbox-q8_0",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &[
            "en", "ar", "da", "de", "el", "es", "fi", "fr", "hi", "it", "ko", "ms", "nl", "no",
            "pl", "pt", "sv", "sw", "tr",
        ],
    },
    LocalSynthesisModelDef {
        id: "index-tts-2.5",
        name: "IndexTTS 2.5",
        description: "Recorded voices in 5 languages. Slow to start; needs a fast GPU.",
        size: 3_504_538_648,
        filename_hint: "index-tts2_5",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["zh", "en", "ja", "es", "ar"],
    },
    LocalSynthesisModelDef {
        id: "omnivoice",
        name: "OmniVoice",
        description: "Recorded voices in hundreds of languages. For non-commercial use only.",
        size: 1_351_874_648,
        filename_hint: "omnivoice",
        recommended: false,
        applies_speed: true,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &[
            "en", "zh", "ja", "ko", "de", "fr", "es", "it", "pt", "ru", "ar", "hi", "nl", "pl",
            "tr", "vi", "id", "th", "uk", "sv",
        ],
    },
    LocalSynthesisModelDef {
        id: "higgs-audio-v3",
        name: "Higgs Audio v3",
        description: "Recorded voices, for English and Chinese. Needs a GPU. For non-commercial research only.",
        size: 5_096_937_688,
        filename_hint: "higgs-audio-v3",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["en", "zh"],
    },
    LocalSynthesisModelDef {
        id: "breeze-tts-2",
        name: "Breeze TTS 2",
        description: "Recorded voices, for Taiwanese Mandarin and English. Needs a GPU. For non-commercial research only.",
        size: 5_081_248_888,
        filename_hint: "breeze-tts-2",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["zh", "en"],
    },
    LocalSynthesisModelDef {
        id: "kale-tts-1-nano",
        name: "Kale TTS Nano",
        description: "Ten English voices in 39 MB. Fast on any computer.",
        size: 39_357_540,
        filename_hint: "kale-tts-1-nano",
        recommended: false,
        applies_speed: true,
        voices: KALE_VOICES,
        voice_names: KALE_VOICE_NAMES,
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "kale-tts-1-tiny",
        name: "Kale TTS Tiny",
        description: "Ten English voices. Small, and fast on any computer.",
        size: 194_146_596,
        filename_hint: "kale-tts-1-tiny",
        recommended: false,
        applies_speed: true,
        voices: KALE_VOICES,
        voice_names: KALE_VOICE_NAMES,
        languages: &["en"],
    },
    LocalSynthesisModelDef {
        id: "gradium-phonon-multilingual",
        name: "Gradium Phonon",
        description: "One voice in 5 languages. Tiny and fast. For non-commercial use only.",
        size: 95_528_936,
        filename_hint: "phonon-40m-multilingual",
        recommended: false,
        applies_speed: false,
        voices: &["default"],
        voice_names: &[("default", "Default")],
        languages: &["en", "fr", "de", "es", "pt"],
    },
    LocalSynthesisModelDef {
        id: "gradium-phonon-french",
        name: "Gradium Phonon Français",
        description: "One voice, made for French. Tiny and fast. For non-commercial use only.",
        size: 95_528_808,
        filename_hint: "phonon-40m-fr",
        recommended: false,
        applies_speed: false,
        voices: &["default"],
        voice_names: &[("default", "Default")],
        languages: &["fr"],
    },
    LocalSynthesisModelDef {
        id: "voxmel-tts-0.6b",
        name: "VoxMel 0.6B",
        description: "Recorded voices, for English and Chinese.",
        size: 1_041_384_664,
        filename_hint: "voxmel-tts-0.6b",
        recommended: false,
        applies_speed: false,
        voices: CLIP_VOICE_IDS,
        voice_names: CLIP_VOICE_NAMES,
        languages: &["en", "zh"],
    },
];

fn is_known_local_model(id: &str) -> bool {
    id == WORD_TIMING_MODEL_ID || LOCAL_SYNTHESIS_MODELS.iter().any(|m| m.id == id)
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SynthesisWord {
    pub(crate) start: usize,
    pub(crate) end: usize,
    pub(crate) start_seconds: f64,
    pub(crate) end_seconds: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SynthesisLevel {
    pub(crate) seconds: f64,
    pub(crate) level: f64,
}

#[derive(Clone, Copy, Default)]
struct JobProgress {
    chunks: usize,
    words: usize,
    levels: usize,
    done: bool,
    timed: bool,
}

struct JobInner {
    chunks: Vec<Vec<u8>>,
    words: Vec<SynthesisWord>,
    levels: Vec<SynthesisLevel>,
    duration: Mp3Duration,
    pcm_duration_seconds: f64,
    failed: bool,
    expired: bool,
    readers: usize,
    ever_read: bool,
    idle: u64,
    abort_handle: Option<tokio::task::AbortHandle>,
}

struct StreamJob {
    inner: Mutex<JobInner>,
    progress_tx: watch::Sender<JobProgress>,
}

impl StreamJob {
    fn new() -> Arc<Self> {
        let (progress_tx, _) = watch::channel(JobProgress::default());
        Arc::new(Self {
            inner: Mutex::new(JobInner {
                chunks: Vec::new(),
                words: Vec::new(),
                levels: Vec::new(),
                duration: Mp3Duration::new(),
                pcm_duration_seconds: 0.0,
                failed: false,
                expired: false,
                readers: 0,
                ever_read: false,
                idle: 0,
                abort_handle: None,
            }),
            progress_tx,
        })
    }

    fn push_chunk(&self, chunk: Vec<u8>) {
        let count = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.duration.push(&chunk);
            guard.chunks.push(chunk);
            guard.chunks.len()
        };
        self.progress_tx.send_modify(|p| p.chunks = count);
    }

    fn push_pcm_chunk(&self, chunk: Vec<u8>, duration_seconds: f64) {
        let count = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.pcm_duration_seconds += duration_seconds;
            guard.chunks.push(chunk);
            guard.chunks.len()
        };
        self.progress_tx.send_modify(|p| p.chunks = count);
    }

    fn push_words(&self, words: Vec<SynthesisWord>) {
        if words.is_empty() {
            return;
        }
        let count = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.words.extend(words);
            guard.words.len()
        };
        self.progress_tx.send_modify(|p| p.words = count);
    }

    fn push_levels(&self, levels: Vec<SynthesisLevel>) {
        if levels.is_empty() {
            return;
        }
        let count = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.levels.extend(levels);
            guard.levels.len()
        };
        self.progress_tx.send_modify(|p| p.levels = count);
    }

    fn finish(&self, failed: bool) {
        let chunks = {
            let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            guard.failed = failed;
            guard.chunks.len()
        };
        self.progress_tx.send_modify(|p| {
            p.chunks = chunks;
            p.done = true;
            p.timed = true;
        });
    }
}

pub(crate) struct SynthesisService {
    installed: Mutex<HashSet<String>>,
    linked: Mutex<HashMap<String, String>>,
    openrouter_catalog: AsyncMutex<Option<(Instant, Vec<Value>)>>,
    jobs: Arc<Mutex<IndexMap<String, Arc<StreamJob>>>>,
}

impl SynthesisService {
    pub(crate) fn new() -> Self {
        Self {
            installed: Mutex::new(HashSet::new()),
            linked: Mutex::new(HashMap::new()),
            openrouter_catalog: AsyncMutex::new(None),
            jobs: Arc::new(Mutex::new(IndexMap::new())),
        }
    }

    fn has_job_capacity_or_evictable(&self) -> bool {
        let jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
        if jobs.len() < MAX_SYNTHESIS_JOBS {
            return true;
        }
        jobs.values().any(|existing| {
            let inner = existing.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.readers == 0
        })
    }

    #[cfg(test)]
    pub(crate) fn job_count(&self) -> usize {
        self.jobs.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    #[cfg(test)]
    pub(crate) fn abort_job(&self, token: &str) -> bool {
        let job = self
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(token)
            .cloned();
        let Some(job) = job else {
            return false;
        };
        let abort = job
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .abort_handle
            .clone();
        if let Some(handle) = abort {
            handle.abort();
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub(crate) fn mark_job_expired(&self, token: &str) -> bool {
        let job = self
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(token)
            .cloned();
        let Some(job) = job else {
            return false;
        };
        job.inner.lock().unwrap_or_else(|e| e.into_inner()).expired = true;
        true
    }

    pub(crate) fn word_timing_model(&self) -> Value {
        let installed = self
            .installed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(WORD_TIMING_MODEL_ID);
        json!({
            "state": if installed { "installed" } else { "downloadable" },
            "size": WORD_TIMING_MODEL_SIZE,
        })
    }

    pub(crate) fn with_word_timing(&self, mut catalog: Value) -> Value {
        if catalog["wordTimings"].as_str() != Some("provider") {
            catalog["wordTimingModel"] = self.word_timing_model();
        }
        catalog
    }

    pub(crate) fn local_catalog(&self, can_read_fs: bool) -> Value {
        let installed = self
            .installed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let linked = self
            .linked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let models: Vec<Value> = LOCAL_SYNTHESIS_MODELS
            .iter()
            .map(|def| {
                let is_installed = installed.contains(def.id);
                let mut install = json!({
                    "state": if is_installed { "installed" } else { "downloadable" },
                    "size": def.size,
                });
                if is_installed && can_read_fs {
                    if let Some(path) = linked.get(def.id) {
                        install["linkedFrom"] = json!(path);
                    }
                }
                let mut entry = json!({
                    "id": def.id,
                    "name": def.name,
                    "description": def.description,
                    "voices": def.voices,
                    "languages": def.languages,
                    "install": install,
                });
                let mut names = Map::new();
                for &(id, name) in def.voice_names {
                    names.insert(id.to_owned(), json!(name));
                }
                if def.id == "kitten-tts-2" {
                    for &voice in def.voices {
                        if let Some(display) = split_camel_case_name(voice) {
                            names.insert(voice.to_owned(), json!(display));
                        }
                    }
                }
                if !names.is_empty() {
                    entry["voiceNames"] = Value::Object(names);
                }
                if def.recommended {
                    entry["recommended"] = json!(true);
                }
                if !def.applies_speed {
                    entry["speedAppliedByProvider"] = json!(false);
                }
                entry
            })
            .collect();
        self.with_word_timing(json!({
            "defaultModel": LOCAL_SYNTHESIS_MODELS[0].id,
            "apiKeyProvider": Value::Null,
            "supportsModelSelection": LOCAL_SYNTHESIS_MODELS.len() > 1,
            "supportsVoiceSelection": true,
            "speedAppliedByProvider": true,
            "models": models,
        }))
    }

    pub(crate) fn prepare_local(&self, input: &Value) -> Result<(), SpeechError> {
        let model = input
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| s.encode_utf16().count() <= 160)
            .ok_or(SpeechError::Invalid("invalid_command"))?;
        let _ = model;
        Ok(())
    }

    pub(crate) fn download_local(
        &self,
        input: &Value,
        can_read_fs: bool,
    ) -> Result<Value, SpeechError> {
        let model_id = parse_model_id(input)?;
        if !is_known_local_model(model_id) {
            return Err(SpeechError::Invalid("invalid_command"));
        }
        self.installed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(model_id.to_owned());
        Ok(self.local_catalog(can_read_fs))
    }

    pub(crate) fn cancel_local(
        &self,
        input: &Value,
        can_read_fs: bool,
    ) -> Result<Value, SpeechError> {
        let _model_id = parse_model_id(input)?;
        Ok(self.local_catalog(can_read_fs))
    }

    pub(crate) fn remove_local(
        &self,
        input: &Value,
        can_read_fs: bool,
    ) -> Result<Value, SpeechError> {
        let model_id = parse_model_id(input)?;
        if !is_known_local_model(model_id) {
            return Err(SpeechError::Invalid("invalid_command"));
        }
        self.installed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(model_id);
        self.linked
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(model_id);
        Ok(self.local_catalog(can_read_fs))
    }

    pub(crate) async fn link_local(&self, input: &Value) -> Result<Value, SpeechError> {
        let raw_path = input
            .get("path")
            .and_then(Value::as_str)
            .filter(|p| !p.trim().is_empty() && p.encode_utf16().count() <= 4096)
            .ok_or(SpeechError::Invalid("invalid_command"))?
            .to_owned();
        let matched = tokio::task::spawn_blocking(move || scan_local_link_candidates(&raw_path))
            .await
            .map_err(|_| SpeechError::Internal)?;
        if matched.is_empty() {
            return Err(SpeechError::Invalid("invalid_command"));
        }
        {
            let mut installed = self.installed.lock().unwrap_or_else(|e| e.into_inner());
            let mut linked = self.linked.lock().unwrap_or_else(|e| e.into_inner());
            for (id, file_path) in matched {
                installed.insert(id.to_owned());
                linked.insert(id.to_owned(), file_path);
            }
        }
        // Linking requires filesystem:read, so linkedFrom is always visible here.
        Ok(self.local_catalog(true))
    }

    pub(crate) fn check_local_stream_ready(&self, model: &str) -> Result<(), SpeechError> {
        let target = if model.is_empty() {
            LOCAL_SYNTHESIS_MODELS[0].id
        } else {
            model
        };
        if !LOCAL_SYNTHESIS_MODELS.iter().any(|m| m.id == target) {
            return Err(SpeechError::Synthesis("local", "model-unavailable"));
        }
        let installed = self
            .installed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(target);
        if !installed {
            return Err(SpeechError::Synthesis("local", "missing-model"));
        }
        // Native audio.cpp runtime is not bundled in Ferrum.
        Err(SpeechError::Synthesis("local", "unavailable"))
    }

    pub(crate) async fn cloud_catalog(
        &self,
        http: &Client,
        settings: &crate::settings::Settings,
        endpoints: &CloudEndpoints,
        provider: &'static str,
    ) -> Result<Value, SpeechError> {
        let base_catalog = match provider {
            "xai" => json!({
                "defaultModel": "grok-tts",
                "apiKeyProvider": "xai",
                "supportsModelSelection": true,
                "supportsVoiceSelection": true,
                "speedAppliedByProvider": true,
            }),
            "openrouter" => json!({
                "defaultModel": "",
                "apiKeyProvider": "openrouter",
                "supportsModelSelection": true,
                "supportsVoiceSelection": true,
                "speedAppliedByProvider": false,
            }),
            "elevenlabs" => json!({
                "defaultModel": ELEVENLABS_DEFAULT_MODEL,
                "apiKeyProvider": "elevenlabs",
                "supportsModelSelection": true,
                "supportsVoiceSelection": true,
                "speedAppliedByProvider": false,
                "wordTimings": "provider",
            }),
            _ => return Err(SpeechError::Invalid("invalid_command")),
        };

        let result = match provider {
            "openrouter" => self
                .fetch_openrouter_models(http, &endpoints.openrouter)
                .await
                .map(|models| {
                    let default_model = if models
                        .iter()
                        .any(|m| m["id"].as_str() == Some(OPENROUTER_DEFAULT_SYNTHESIS_MODEL))
                    {
                        OPENROUTER_DEFAULT_SYNTHESIS_MODEL.to_owned()
                    } else {
                        models
                            .first()
                            .and_then(|m| m["id"].as_str())
                            .unwrap_or("")
                            .to_owned()
                    };
                    (default_model, models)
                }),
            "xai" => self
                .fetch_xai_models(http, settings, &endpoints.xai)
                .await
                .map(|models| ("grok-tts".to_owned(), models)),
            "elevenlabs" => self
                .fetch_elevenlabs_models(http, settings, &endpoints.elevenlabs)
                .await
                .map(|models| (ELEVENLABS_DEFAULT_MODEL.to_owned(), models)),
            _ => unreachable!(),
        };

        let mut catalog = base_catalog;
        match result {
            Ok((default_model, models)) => {
                catalog["defaultModel"] = json!(default_model);
                catalog["models"] = Value::Array(models);
            }
            Err(SpeechError::Synthesis(p, reason)) => {
                catalog["models"] = json!([]);
                catalog["error"] = json!(synthesis_error_message(p, reason));
            }
            Err(other) => return Err(other),
        }
        Ok(self.with_word_timing(catalog))
    }

    async fn fetch_openrouter_models(
        &self,
        http: &Client,
        base_url: &str,
    ) -> Result<Vec<Value>, SpeechError> {
        let mut cache = self.openrouter_catalog.lock().await;
        if let Some((at, models)) = cache.as_ref() {
            if at.elapsed() < Duration::from_secs(600) {
                return Ok(models.clone());
            }
        }
        let unavailable = || SpeechError::Synthesis("openrouter", "unavailable");
        let url = format!(
            "{}/api/v1/models?output_modalities=speech",
            base_url.trim_end_matches('/')
        );
        let response = http
            .get(&url)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .map_err(|_| unavailable())?;
        if response.status().as_u16() != 200 {
            return Err(unavailable());
        }
        let bytes = read_limited_body(response, "openrouter", MAX_CATALOG_BYTES).await?;
        #[derive(Deserialize)]
        struct Resp {
            data: Vec<Entry>,
        }
        #[derive(Deserialize)]
        struct Entry {
            id: String,
            name: Option<String>,
            supported_voices: Option<Vec<String>>,
        }
        let parsed: Resp = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        let models: Vec<Value> = parsed
            .data
            .into_iter()
            .map(|m| {
                let name = m
                    .name
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&m.id)
                    .to_owned();
                json!({
                    "id": m.id,
                    "name": name,
                    "voices": m.supported_voices.unwrap_or_default(),
                })
            })
            .collect();
        *cache = Some((Instant::now(), models.clone()));
        Ok(models)
    }

    async fn fetch_xai_models(
        &self,
        http: &Client,
        settings: &crate::settings::Settings,
        base_url: &str,
    ) -> Result<Vec<Value>, SpeechError> {
        let key = resolve_synthesis_key(settings, "xai").await?;
        let unavailable = || SpeechError::Synthesis("xai", "unavailable");
        let url = format!("{}/v1/tts/voices", base_url.trim_end_matches('/'));
        let response = http
            .get(&url)
            .timeout(Duration::from_secs(10))
            .bearer_auth(&key)
            .send()
            .await
            .map_err(|_| unavailable())?;
        if response.status().as_u16() != 200 {
            return Err(unavailable());
        }
        let bytes = read_limited_body(response, "xai", MAX_CATALOG_BYTES).await?;
        #[derive(Deserialize)]
        struct Voices {
            voices: Vec<VoiceEntry>,
        }
        #[derive(Deserialize)]
        struct VoiceEntry {
            voice_id: String,
        }
        let parsed: Voices = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        let voices: Vec<String> = parsed.voices.into_iter().map(|v| v.voice_id).collect();
        Ok(vec![json!({
            "id": "grok-tts",
            "name": "Grok TTS",
            "voices": voices,
        })])
    }

    async fn fetch_elevenlabs_models(
        &self,
        http: &Client,
        settings: &crate::settings::Settings,
        base_url: &str,
    ) -> Result<Vec<Value>, SpeechError> {
        let key = resolve_synthesis_key(settings, "elevenlabs").await?;
        let models_url = format!("{}/v1/models", base_url.trim_end_matches('/'));
        let voices_url = format!("{}/v2/voices?page_size=100", base_url.trim_end_matches('/'));

        let fetch_one = |url: String| {
            let http = http.clone();
            let key = key.clone();
            async move {
                let response = http
                    .get(&url)
                    .timeout(Duration::from_secs(10))
                    .header("xi-api-key", &key)
                    .send()
                    .await
                    .map_err(|_| SpeechError::Synthesis("elevenlabs", "unavailable"))?;
                let status = response.status().as_u16();
                if status != 200 {
                    return Err(SpeechError::Synthesis(
                        "elevenlabs",
                        synthesis_http_reason(status),
                    ));
                }
                read_limited_body(response, "elevenlabs", MAX_CATALOG_BYTES).await
            }
        };

        let (models_bytes, voices_bytes) =
            tokio::try_join!(fetch_one(models_url), fetch_one(voices_url))?;

        let unavailable = || SpeechError::Synthesis("elevenlabs", "unavailable");
        #[derive(Deserialize)]
        struct ModelEntry {
            model_id: String,
            name: Option<String>,
            can_do_text_to_speech: Option<bool>,
        }
        #[derive(Deserialize)]
        struct VoicesResp {
            voices: Vec<VoiceEntry>,
        }
        #[derive(Deserialize)]
        struct VoiceEntry {
            voice_id: String,
            name: String,
        }
        let models: Vec<ModelEntry> =
            serde_json::from_slice(&models_bytes).map_err(|_| unavailable())?;
        let voices: VoicesResp =
            serde_json::from_slice(&voices_bytes).map_err(|_| unavailable())?;
        let voice_ids: Vec<String> = voices.voices.iter().map(|v| v.voice_id.clone()).collect();
        let mut voice_names = Map::new();
        for v in voices.voices {
            voice_names.insert(v.voice_id, json!(v.name));
        }
        let voice_names_val = Value::Object(voice_names);
        Ok(models
            .into_iter()
            .filter(|m| m.can_do_text_to_speech != Some(false))
            .map(|m| {
                let name = m
                    .name
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&m.model_id)
                    .to_owned();
                json!({
                    "id": m.model_id,
                    "name": name,
                    "voices": voice_ids,
                    "voiceNames": voice_names_val,
                })
            })
            .collect())
    }

    pub(crate) async fn start_stream(
        self: &Arc<Self>,
        http: Client,
        settings: Arc<crate::settings::Settings>,
        endpoints: CloudEndpoints,
        provider: &'static str,
        request: SynthesisRequest,
    ) -> Result<String, SpeechError> {
        if provider == "local" {
            self.check_local_stream_ready(&request.model)?;
            unreachable!();
        }
        if !self.has_job_capacity_or_evictable() {
            return Err(SpeechError::Synthesis(provider, "unavailable"));
        }
        let job = StreamJob::new();
        let (first_tx, first_rx) = oneshot::channel::<Result<(), SpeechError>>();
        let this = Arc::clone(self);
        let job_clone = Arc::clone(&job);

        let handle = tokio::spawn(async move {
            // Ensure abnormal task termination (abort or panic) wakes any active
            // audio/timings subscribers with `done = true, failed = true` instead of hanging.
            struct FinishOnDrop(Option<Arc<StreamJob>>);
            impl Drop for FinishOnDrop {
                fn drop(&mut self) {
                    if let Some(job) = self.0.take() {
                        job.finish(true);
                    }
                }
            }
            let mut finish_guard = FinishOnDrop(Some(Arc::clone(&job_clone)));

            let mut first_tx = Some(first_tx);
            let res = run_cloud_synthesis(
                &this,
                &http,
                &settings,
                &endpoints,
                provider,
                request,
                &job_clone,
                &mut first_tx,
            )
            .await;
            let failed = res.is_err();
            let has_audio = !job_clone
                .inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .chunks
                .is_empty();
            job_clone.finish(failed);
            finish_guard.0 = None;
            if let Some(tx) = first_tx.take() {
                match res {
                    Err(err) => {
                        let _ = tx.send(Err(err));
                    }
                    Ok(()) if has_audio => {
                        let _ = tx.send(Ok(()));
                    }
                    Ok(()) => {
                        let _ = tx.send(Err(SpeechError::Synthesis(provider, "unavailable")));
                    }
                }
            }
        });
        job.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .abort_handle = Some(handle.abort_handle());

        // Matches v0.1.15 `Deferred.await(first).pipe(Effect.onInterrupt(() => Fiber.interrupt(synthesis)))`:
        // if the caller disconnects/cancels before the stream is registered, abort the spawned task.
        struct AbortOnDrop(Option<tokio::task::AbortHandle>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }
        let mut abort_guard = AbortOnDrop(Some(handle.abort_handle()));

        match first_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                return Err(err);
            }
            Err(_) => {
                return Err(SpeechError::Synthesis(provider, "unavailable"));
            }
        }

        let token = Uuid::new_v4().to_string();
        let evicted_aborts: Vec<tokio::task::AbortHandle> = {
            let mut jobs = self.jobs.lock().unwrap_or_else(|e| e.into_inner());
            let mut aborts = Vec::new();
            while jobs.len() >= MAX_SYNTHESIS_JOBS {
                let victim_idx = jobs
                    .iter()
                    .enumerate()
                    .find_map(|(idx, (_, existing))| {
                        let done = existing.progress_tx.borrow().done;
                        let inner = existing.inner.lock().unwrap_or_else(|e| e.into_inner());
                        (done && inner.readers == 0).then_some(idx)
                    })
                    .or_else(|| {
                        jobs.iter().enumerate().find_map(|(idx, (_, existing))| {
                            let inner = existing.inner.lock().unwrap_or_else(|e| e.into_inner());
                            (inner.readers == 0).then_some(idx)
                        })
                    });
                let Some(idx) = victim_idx else {
                    return Err(SpeechError::Synthesis(provider, "unavailable"));
                };
                if let Some((_, victim)) = jobs.shift_remove_index(idx) {
                    let mut inner = victim.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.expired = true;
                    if let Some(abort) = inner.abort_handle.clone() {
                        aborts.push(abort);
                    }
                }
            }
            jobs.insert(token.clone(), Arc::clone(&job));
            aborts
        };
        abort_guard.0 = None;
        for abort in evicted_aborts {
            abort.abort();
        }
        schedule_idle_expiry(Arc::clone(&self.jobs), token.clone(), job);
        Ok(token)
    }

    pub(crate) async fn timings(
        &self,
        token: &str,
        after: usize,
        levels_after: Option<usize>,
    ) -> Value {
        let job = self
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(token)
            .cloned();
        let Some(job) = job else {
            return json!({ "words": [], "done": true });
        };

        let mut rx = job.progress_tx.subscribe();
        let ready = |p: &JobProgress| {
            p.timed || p.words > after || levels_after.is_some_and(|n| p.levels > n)
        };
        if !ready(&rx.borrow()) {
            let _ = tokio::time::timeout(TIMINGS_WAIT, async {
                loop {
                    if rx.changed().await.is_err() {
                        break;
                    }
                    if ready(&rx.borrow()) {
                        break;
                    }
                }
            })
            .await;
        }

        let timed = rx.borrow().timed;
        let guard = job.inner.lock().unwrap_or_else(|e| e.into_inner());
        let words: Vec<SynthesisWord> = guard.words.get(after..).unwrap_or(&[]).to_vec();
        let mut out = json!({
            "words": words,
            "done": timed,
        });
        if let Some(la) = levels_after {
            let levels: Vec<SynthesisLevel> = guard.levels.get(la..).unwrap_or(&[]).to_vec();
            out["levels"] = json!(levels);
        }
        if timed && !guard.failed {
            out["durationSeconds"] = json!(guard.duration.seconds + guard.pcm_duration_seconds);
        }
        out
    }

    pub(crate) fn read_audio(
        &self,
        token: &str,
        at: Option<f64>,
    ) -> Option<impl Stream<Item = Result<Vec<u8>, std::io::Error>> + Send + 'static> {
        let job = self
            .jobs
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(token)
            .cloned()?;
        let (head, served) = {
            let mut guard = job.inner.lock().unwrap_or_else(|e| e.into_inner());
            if guard.expired {
                return None;
            }
            let head = if let Some(seconds) = at {
                let bytes = join_chunks(&guard.chunks);
                let frame = mp3_frame_at(&bytes, seconds)?;
                Some(bytes[frame.offset..].to_vec())
            } else {
                None
            };
            let served = if at.is_some() { guard.chunks.len() } else { 0 };
            guard.readers += 1;
            guard.ever_read = true;
            guard.idle += 1;
            (head, served)
        };

        let jobs = Arc::clone(&self.jobs);
        let token_owned = token.to_owned();

        struct ReaderGuard {
            jobs: Arc<Mutex<IndexMap<String, Arc<StreamJob>>>>,
            token: String,
            job: Arc<StreamJob>,
        }
        impl Drop for ReaderGuard {
            fn drop(&mut self) {
                let should_expire = {
                    let mut guard = self.job.inner.lock().unwrap_or_else(|e| e.into_inner());
                    guard.readers = guard.readers.saturating_sub(1);
                    guard.readers == 0
                };
                if should_expire {
                    schedule_idle_expiry(
                        Arc::clone(&self.jobs),
                        self.token.clone(),
                        Arc::clone(&self.job),
                    );
                }
            }
        }

        let reader_guard = ReaderGuard {
            jobs,
            token: token_owned,
            job: Arc::clone(&job),
        };

        let stream = async_stream(reader_guard, job, head, served);
        Some(stream)
    }
}

fn async_stream<G>(
    guard: G,
    job: Arc<StreamJob>,
    head: Option<Vec<u8>>,
    served: usize,
) -> impl Stream<Item = Result<Vec<u8>, std::io::Error>> + Send + 'static
where
    G: Send + 'static,
{
    let rx = job.progress_tx.subscribe();
    let initial = (Some(guard), job, head, served, rx, false);
    futures_util::stream::unfold(
        initial,
        |(mut guard, job, mut head, mut sent, mut rx, ended)| async move {
            if ended {
                drop(guard.take());
                return None;
            }
            if let Some(bytes) = head.take() {
                if !bytes.is_empty() {
                    return Some((Ok(bytes), (guard, job, None, sent, rx, false)));
                }
            }
            loop {
                let (batch, done, failed) = {
                    let inner = job.inner.lock().unwrap_or_else(|e| e.into_inner());
                    let p = *rx.borrow();
                    let end = p.chunks.min(inner.chunks.len());
                    let batch = if end > sent {
                        let combined = join_chunks(&inner.chunks[sent..end]);
                        sent = end;
                        Some(combined)
                    } else {
                        None
                    };
                    (batch, p.done, inner.failed)
                };
                if let Some(bytes) = batch {
                    if !bytes.is_empty() {
                        return Some((Ok(bytes), (guard, job, None, sent, rx, false)));
                    }
                }
                if done {
                    if failed {
                        return Some((
                            Err(std::io::Error::other("Speech synthesis failed.")),
                            (guard, job, None, sent, rx, true),
                        ));
                    }
                    drop(guard.take());
                    return None;
                }
                if rx.changed().await.is_err() {
                    drop(guard.take());
                    return None;
                }
            }
        },
    )
}

fn schedule_idle_expiry(
    jobs: Arc<Mutex<IndexMap<String, Arc<StreamJob>>>>,
    token: String,
    job: Arc<StreamJob>,
) {
    let (generation, delay) = {
        let mut inner = job.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.idle += 1;
        let done = job.progress_tx.borrow().done;
        let delay = if done {
            FINISHED_RETENTION
        } else if inner.ever_read {
            RECONNECT_GRACE
        } else {
            UNREAD_GRACE
        };
        (inner.idle, delay)
    };
    tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let abort = {
            let mut inner = job.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.idle != generation || inner.readers > 0 || inner.expired {
                return;
            }
            inner.expired = true;
            inner.abort_handle.clone()
        };
        jobs.lock()
            .unwrap_or_else(|e| e.into_inner())
            .shift_remove(&token);
        if let Some(handle) = abort {
            handle.abort();
        }
    });
}

#[derive(Clone)]
pub(crate) struct CloudEndpoints {
    pub(crate) xai: String,
    pub(crate) openrouter: String,
    pub(crate) elevenlabs: String,
}

impl Default for CloudEndpoints {
    fn default() -> Self {
        Self {
            xai: "https://api.x.ai".to_owned(),
            openrouter: "https://openrouter.ai".to_owned(),
            elevenlabs: "https://api.elevenlabs.io".to_owned(),
        }
    }
}

async fn resolve_synthesis_key(
    settings: &crate::settings::Settings,
    provider: &'static str,
) -> Result<String, SpeechError> {
    let source = settings
        .get_speech_key(provider)
        .map_err(|_| SpeechError::Internal)?;
    if source.is_null() || source == "" {
        return Err(SpeechError::Synthesis(provider, "missing-key"));
    }
    let internal = settings.internal().map_err(|_| SpeechError::Internal)?;
    let key = settings
        .resolver
        .resolve(
            &internal,
            &source,
            crate::settings::secrets::ReadMode::Invalidate,
        )
        .await
        .filter(|s| valid_key(s))
        .ok_or(SpeechError::Synthesis(provider, "unreadable-key"))?;
    let current = settings
        .get_speech_key(provider)
        .map_err(|_| SpeechError::Internal)?;
    if current != source {
        return Err(SpeechError::Synthesis(provider, "key-changed"));
    }
    Ok(key)
}

async fn read_limited_body(
    response: reqwest::Response,
    provider: &'static str,
    limit: usize,
) -> Result<Vec<u8>, SpeechError> {
    let unavailable = || SpeechError::Synthesis(provider, "unavailable");
    let mut stream = response.bytes_stream();
    let mut buf = Vec::new();
    while let Some(next) = stream.next().await {
        let chunk = next.map_err(|_| unavailable())?;
        if buf.len() + chunk.len() > limit {
            return Err(unavailable());
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(buf)
}

#[allow(clippy::too_many_arguments)]
async fn run_cloud_synthesis(
    service: &SynthesisService,
    http: &Client,
    settings: &crate::settings::Settings,
    endpoints: &CloudEndpoints,
    provider: &'static str,
    request: SynthesisRequest,
    job: &StreamJob,
    first_tx: &mut Option<oneshot::Sender<Result<(), SpeechError>>>,
) -> Result<(), SpeechError> {
    let spans = split_read_aloud_spans(&request.text, CLOUD_SYNTHESIS_TEXT_LIMIT);
    let from = request
        .from
        .filter(|&f| f < request.text.encode_utf16().count())
        .unwrap_or(0);
    // Only ElevenLabs emits word timings (and Ferrum has no local aligner), so
    // xAI/OpenRouter release audio immediately even when `from > 0`.
    let mut lead = (from > 0 && provider == "elevenlabs").then(|| LeadBuffer {
        from,
        held: Vec::new(),
        words: Vec::new(),
        levels: Vec::new(),
        cut: None,
    });

    let mut elapsed = 0.0_f64;
    let mut total_size = 0usize;
    for (span_start, span_text) in spans {
        let piece_req = SynthesisRequest {
            text: span_text.clone(),
            ..request.clone()
        };
        let piece_offset = elapsed;
        let mut piece_duration = Mp3Duration::new();
        let mut piece_pcm_seconds = 0.0_f64;

        // Snapshot credential before any async model lookup (mirrors CloudSpeech.ts).
        let initial_source = settings
            .get_speech_key(provider)
            .map_err(|_| SpeechError::Internal)?;

        let req_builder = match provider {
            "xai" => {
                let voice = if piece_req.voice.is_empty() {
                    XAI_DEFAULT_VOICE
                } else {
                    piece_req.voice.as_str()
                };
                http.post(format!("{}/v1/tts", endpoints.xai.trim_end_matches('/')))
                    .json(&json!({
                        "text": piece_req.text,
                        "voice_id": voice,
                        "language": piece_req.language,
                        "speed": piece_req.speed,
                        "output_format": { "codec": "mp3", "sample_rate": XAI_SPEECH_RATE },
                    }))
            }
            "openrouter" => {
                if piece_req.model.is_empty() {
                    return Err(SpeechError::Synthesis("openrouter", "model-unavailable"));
                }
                let voice = if !piece_req.voice.is_empty() {
                    Some(piece_req.voice.clone())
                } else {
                    let models = service
                        .fetch_openrouter_models(http, &endpoints.openrouter)
                        .await?;
                    models
                        .iter()
                        .find(|m| m["id"].as_str() == Some(piece_req.model.as_str()))
                        .and_then(|m| m["voices"].as_array())
                        .and_then(|v| v.first())
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                };
                let mut body = json!({
                    "input": piece_req.text,
                    "model": piece_req.model,
                    "response_format": "mp3",
                });
                if let Some(v) = voice {
                    body["voice"] = json!(v);
                }
                http.post(format!(
                    "{}/api/v1/audio/speech",
                    endpoints.openrouter.trim_end_matches('/')
                ))
                .json(&body)
            }
            "elevenlabs" => {
                let voice = if piece_req.voice.is_empty() {
                    ELEVENLABS_DEFAULT_VOICE
                } else {
                    piece_req.voice.as_str()
                };
                let model_id = if piece_req.model.is_empty() {
                    ELEVENLABS_DEFAULT_MODEL
                } else {
                    piece_req.model.as_str()
                };
                let encoded_voice = utf8_percent_encode(voice, ENCODE_URI_COMPONENT);
                http.post(format!(
                    "{}/v1/text-to-speech/{encoded_voice}/stream/with-timestamps?output_format=mp3_44100_64",
                    endpoints.elevenlabs.trim_end_matches('/')
                ))
                .json(&json!({
                    "text": piece_req.text,
                    "model_id": model_id,
                }))
            }
            _ => unreachable!(),
        };

        if initial_source.is_null() || initial_source == "" {
            return Err(SpeechError::Synthesis(provider, "missing-key"));
        }
        let internal = settings.internal().map_err(|_| SpeechError::Internal)?;
        let key = settings
            .resolver
            .resolve(
                &internal,
                &initial_source,
                crate::settings::secrets::ReadMode::Invalidate,
            )
            .await
            .filter(|s| valid_key(s))
            .ok_or(SpeechError::Synthesis(provider, "unreadable-key"))?;
        let current_source = settings
            .get_speech_key(provider)
            .map_err(|_| SpeechError::Internal)?;
        if current_source != initial_source {
            return Err(SpeechError::Synthesis(provider, "key-changed"));
        }

        let req_builder = if provider == "elevenlabs" {
            req_builder.header("xi-api-key", &key)
        } else {
            req_builder.bearer_auth(&key)
        };

        let response = tokio::time::timeout(SYNTHESIS_PIECE_TIMEOUT, req_builder.send())
            .await
            .map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?
            .map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?;

        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(SpeechError::Synthesis(
                provider,
                synthesis_http_reason(status),
            ));
        }

        if provider == "elevenlabs" {
            let mut aligner = AlignedWords::new(&piece_req.text);
            let mut line_buf: Vec<u8> = Vec::new();
            let mut stream = response.bytes_stream();
            while let Some(next) = tokio::time::timeout(SYNTHESIS_STALL_TIMEOUT, stream.next())
                .await
                .map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?
            {
                let chunk = next.map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?;
                if line_buf.len() + chunk.len() > MAX_NDJSON_LINE_BYTES {
                    return Err(SpeechError::Synthesis(provider, "unavailable"));
                }
                line_buf.extend_from_slice(&chunk);
                while let Some(nl) = line_buf.iter().position(|&b| b == b'\n') {
                    let raw_line: Vec<u8> = line_buf.drain(..=nl).collect();
                    let line = std::str::from_utf8(&raw_line[..nl])
                        .map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?
                        .trim();
                    if line.is_empty() {
                        continue;
                    }
                    process_elevenlabs_line(
                        line,
                        &mut aligner,
                        span_start,
                        piece_offset,
                        &mut piece_duration,
                        &mut total_size,
                        &mut lead,
                        job,
                        first_tx,
                    )?;
                }
            }
            if !line_buf.is_empty() {
                let remaining = std::str::from_utf8(&line_buf)
                    .map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?
                    .trim();
                if !remaining.is_empty() {
                    process_elevenlabs_line(
                        remaining,
                        &mut aligner,
                        span_start,
                        piece_offset,
                        &mut piece_duration,
                        &mut total_size,
                        &mut lead,
                        job,
                        first_tx,
                    )?;
                }
            }
            let tail_words = aligner
                .end()
                .into_iter()
                .map(|w| SynthesisWord {
                    start: w.start + span_start,
                    end: w.end + span_start,
                    start_seconds: round_ms(w.start_seconds + piece_offset),
                    end_seconds: round_ms(w.end_seconds + piece_offset),
                })
                .collect::<Vec<_>>();
            emit_words(tail_words, &mut lead, job, first_tx);
        } else {
            let content_type = response
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            let pcm_format = parse_pcm_format(&content_type)
                .map_err(|()| SpeechError::Synthesis(provider, "unavailable"))?;
            let mut stream = response.bytes_stream();
            let mut pcm_seconds = piece_offset;
            let mut pcm_pending: Vec<u8> = Vec::new();
            while let Some(next) = tokio::time::timeout(SYNTHESIS_STALL_TIMEOUT, stream.next())
                .await
                .map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?
            {
                let chunk = next.map_err(|_| SpeechError::Synthesis(provider, "unavailable"))?;
                if chunk.is_empty() {
                    continue;
                }
                total_size = total_size.saturating_add(chunk.len());
                if total_size > MAX_SYNTHESIS_BYTES {
                    return Err(SpeechError::Synthesis(provider, "unavailable"));
                }
                if let Some((rate, channels)) = pcm_format {
                    pcm_pending.extend_from_slice(&chunk);
                    let frame_bytes = (channels as usize) * 2;
                    let whole = pcm_pending.len() - (pcm_pending.len() % frame_bytes);
                    let mut chunk_pcm_seconds = 0.0_f64;
                    if whole > 0 {
                        let samples = decode_mono_pcm16(&pcm_pending[..whole], channels);
                        pcm_pending.drain(..whole);
                        let levels = speech_levels(
                            &samples,
                            rate,
                            pcm_seconds + MP3_ENCODER_DELAY_SAMPLES / rate as f64,
                        );
                        let delta = samples.len() as f64 / rate as f64;
                        pcm_seconds += delta;
                        piece_pcm_seconds += delta;
                        chunk_pcm_seconds = delta;
                        emit_levels(levels, &mut lead, job);
                    }
                    emit_pcm_chunk(chunk.to_vec(), chunk_pcm_seconds, &mut lead, job, first_tx);
                } else {
                    piece_duration.push(&chunk);
                    emit_chunk(chunk.to_vec(), &mut lead, job, first_tx);
                }
            }
        }
        elapsed = piece_offset + piece_duration.seconds + piece_pcm_seconds;
    }

    if let Some(buf) = lead.as_mut() {
        buf.release(true, job, first_tx);
    }
    Ok(())
}

/// Parses an `audio/pcm` or `audio/l16` content-type header's `rate` and `channels`.
/// Returns `Ok(None)` for non-PCM responses (e.g. `audio/mpeg`), `Ok(Some((rate, channels)))`
/// for valid encodable PCM, and `Err(())` for invalid `rate=` / `channels=` parameters.
fn parse_pcm_format(content_type: &str) -> Result<Option<(u32, u32)>, ()> {
    let lower = content_type.trim().to_ascii_lowercase();
    let media = lower.split(';').next().unwrap_or("").trim();
    if media != "audio/pcm" && media != "audio/l16" {
        return Ok(None);
    }
    let mut rate = 24_000u32;
    let mut channels = 1u32;
    for part in lower.split(';').skip(1) {
        if let Some((k, v)) = part.trim().split_once('=') {
            match k.trim() {
                "rate" => {
                    rate = v.trim().parse::<u32>().map_err(|_| ())?;
                }
                "channels" => {
                    channels = v.trim().parse::<u32>().map_err(|_| ())?;
                }
                _ => {}
            }
        }
    }
    if !MP3_SAMPLE_RATES.contains(&rate) || (channels != 1 && channels != 2) {
        return Err(());
    }
    Ok(Some((rate, channels)))
}

fn decode_mono_pcm16(bytes: &[u8], channels: u32) -> Vec<i16> {
    if channels <= 1 {
        bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&sample| i16::from_le_bytes(sample))
            .collect()
    } else {
        bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&[l0, l1, r0, r1]| {
                let left = i16::from_le_bytes([l0, l1]) as i32;
                let right = i16::from_le_bytes([r0, r1]) as i32;
                ((left + right) / 2) as i16
            })
            .collect()
    }
}

fn expand_home_path(raw: &str) -> PathBuf {
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    if raw == "~" {
        if let Some(h) = home {
            return PathBuf::from(h);
        }
    } else if let Some(rest) = raw.strip_prefix("~/").or_else(|| raw.strip_prefix("~\\")) {
        if let Some(h) = home {
            return PathBuf::from(h).join(rest);
        }
    }
    PathBuf::from(raw)
}

/// Resolves parent directory symlinks / `..` segments while preserving the final
/// file component's name (so symlinked model caches like HuggingFace snapshots keep
/// their human-readable filename instead of collapsing to a blob SHA-256).
fn normalize_file_path(path: &Path) -> PathBuf {
    if let (Some(parent), Some(file_name)) = (path.parent(), path.file_name()) {
        if !parent.as_os_str().is_empty() {
            if let Ok(canon_parent) = std::fs::canonicalize(parent) {
                return canon_parent.join(file_name);
            }
        }
    }
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn resolve_link_root(raw_path: &str) -> Option<PathBuf> {
    let resolve = |candidate: &str| {
        let expanded = expand_home_path(candidate);
        let abs = if expanded.is_absolute() {
            expanded
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(&expanded))
                .unwrap_or(expanded)
        };
        let meta = std::fs::metadata(&abs).ok()?;
        if meta.is_file() {
            Some(normalize_file_path(&abs))
        } else {
            std::fs::canonicalize(&abs).ok()
        }
    };
    if let Some(resolved) = resolve(raw_path) {
        return Some(resolved);
    }
    let trimmed = raw_path.trim();
    if trimmed != raw_path {
        return resolve(trimmed);
    }
    None
}

fn match_local_model_filename(name: &str) -> Option<&'static str> {
    let lower = name.to_lowercase();
    // Pick the longest (most specific) hint/ID match so `qwen3-tts-1.7b-base`
    // is never shadowed by `qwen3-tts-1.7b`.
    let mut best: Option<(usize, &'static str)> = None;
    for def in LOCAL_SYNTHESIS_MODELS {
        for key in [def.filename_hint, def.id] {
            if lower.contains(key) && best.is_none_or(|(len, _)| key.len() > len) {
                best = Some((key.len(), def.id));
            }
        }
    }
    best.map(|(_, id)| id)
}

fn scan_local_link_candidates(raw_path: &str) -> Vec<(&'static str, String)> {
    let Some(root) = resolve_link_root(raw_path) else {
        return Vec::new();
    };
    let mut matched: Vec<(&'static str, String)> = Vec::new();
    let mut seen_models: HashSet<&'static str> = HashSet::new();
    let mut visited_dirs: HashSet<PathBuf> = HashSet::new();
    let mut pending: Vec<(PathBuf, usize)> = vec![(root, LINK_SEARCH_DEPTH)];
    let mut visited = 0usize;
    while let Some((entry, depth)) = pending.pop() {
        if visited >= LINK_SEARCH_ENTRIES {
            break;
        }
        visited += 1;
        let Ok(meta) = std::fs::metadata(&entry) else {
            continue;
        };
        if meta.is_file() {
            let entry_match = entry
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(match_local_model_filename);
            let canon = std::fs::canonicalize(&entry).ok();
            let model_id = entry_match.or_else(|| {
                canon
                    .as_deref()
                    .and_then(|p| p.file_name())
                    .and_then(|n| n.to_str())
                    .and_then(match_local_model_filename)
            });
            if let Some(model_id) = model_id {
                if seen_models.insert(model_id) {
                    let linked_path = if entry_match.is_some() {
                        normalize_file_path(&entry)
                    } else {
                        canon.unwrap_or_else(|| normalize_file_path(&entry))
                    };
                    matched.push((model_id, linked_path.to_string_lossy().into_owned()));
                }
            }
        } else if meta.is_dir() && depth > 0 {
            let Ok(canon_dir) = std::fs::canonicalize(&entry) else {
                continue;
            };
            if !visited_dirs.insert(canon_dir) {
                continue;
            }
            if let Ok(entries) = std::fs::read_dir(&entry) {
                for child in entries.flatten() {
                    if visited + pending.len() >= LINK_SEARCH_ENTRIES {
                        break;
                    }
                    pending.push((child.path(), depth - 1));
                }
            }
        }
    }
    matched
}

#[derive(Deserialize)]
struct ElevenLabsChunk {
    audio_base64: Option<String>,
    alignment: Option<CharacterAlignment>,
}

#[derive(Deserialize)]
struct CharacterAlignment {
    characters: Vec<String>,
    character_start_times_seconds: Vec<f64>,
    character_end_times_seconds: Vec<f64>,
}

#[allow(clippy::too_many_arguments)]
fn process_elevenlabs_line(
    line: &str,
    aligner: &mut AlignedWords,
    span_start: usize,
    piece_offset: f64,
    piece_duration: &mut Mp3Duration,
    total_size: &mut usize,
    lead: &mut Option<LeadBuffer>,
    job: &StreamJob,
    first_tx: &mut Option<oneshot::Sender<Result<(), SpeechError>>>,
) -> Result<(), SpeechError> {
    let unavailable = || SpeechError::Synthesis("elevenlabs", "unavailable");
    let chunk: ElevenLabsChunk = serde_json::from_str(line).map_err(|_| unavailable())?;
    if let Some(alignment) = chunk.alignment {
        let words = aligner
            .push(&alignment)
            .into_iter()
            .map(|w| SynthesisWord {
                start: w.start + span_start,
                end: w.end + span_start,
                start_seconds: round_ms(w.start_seconds + piece_offset),
                end_seconds: round_ms(w.end_seconds + piece_offset),
            })
            .collect::<Vec<_>>();
        emit_words(words, lead, job, first_tx);
    }
    if let Some(b64) = chunk.audio_base64 {
        let audio = STANDARD.decode(b64).map_err(|_| unavailable())?;
        if !audio.is_empty() {
            *total_size = total_size.saturating_add(audio.len());
            if *total_size > MAX_SYNTHESIS_BYTES {
                return Err(unavailable());
            }
            piece_duration.push(&audio);
            emit_chunk(audio, lead, job, first_tx);
        }
    }
    Ok(())
}

struct LeadBuffer {
    from: usize,
    held: Vec<u8>,
    words: Vec<SynthesisWord>,
    levels: Vec<SynthesisLevel>,
    cut: Option<f64>,
}

impl LeadBuffer {
    fn release(
        &mut self,
        force: bool,
        job: &StreamJob,
        first_tx: &mut Option<oneshot::Sender<Result<(), SpeechError>>>,
    ) {
        if self.cut.is_some() {
            return;
        }
        let target = self
            .words
            .iter()
            .find(|w| w.end > self.from)
            .map(|w| w.start_seconds);
        if target.is_none() && !force {
            return;
        }
        let frame = target
            .and_then(|s| mp3_frame_at(&self.held, s))
            .or_else(|| {
                force.then_some(Mp3FrameOffset {
                    offset: 0,
                    seconds: 0.0,
                })
            });
        let Some(frame) = frame else {
            return;
        };
        self.cut = Some(frame.seconds);
        let words = shift_words(&self.words, self.from, frame.seconds);
        let levels = shift_levels(&self.levels, frame.seconds);
        let mut audio = std::mem::take(&mut self.held);
        if frame.offset > 0 {
            audio.drain(..frame.offset);
        }
        self.words.clear();
        self.levels.clear();
        if !audio.is_empty() {
            job.push_chunk(audio);
            if let Some(tx) = first_tx.take() {
                let _ = tx.send(Ok(()));
            }
        }
        job.push_words(words);
        job.push_levels(levels);
    }
}

fn shift_words(words: &[SynthesisWord], from: usize, cut: f64) -> Vec<SynthesisWord> {
    words
        .iter()
        .filter(|w| w.end > from)
        .map(|w| SynthesisWord {
            start: w.start,
            end: w.end,
            start_seconds: round_ms((w.start_seconds - cut).max(0.0)),
            end_seconds: round_ms((w.end_seconds - cut).max(0.0)),
        })
        .collect()
}

fn shift_levels(levels: &[SynthesisLevel], cut: f64) -> Vec<SynthesisLevel> {
    levels
        .iter()
        .filter(|l| l.seconds >= cut)
        .map(|l| SynthesisLevel {
            seconds: round_ms(l.seconds - cut),
            level: l.level,
        })
        .collect()
}

fn emit_chunk(
    chunk: Vec<u8>,
    lead: &mut Option<LeadBuffer>,
    job: &StreamJob,
    first_tx: &mut Option<oneshot::Sender<Result<(), SpeechError>>>,
) {
    if let Some(buf) = lead.as_mut() {
        if buf.cut.is_none() {
            buf.held.extend_from_slice(&chunk);
            buf.release(false, job, first_tx);
            return;
        }
    }
    job.push_chunk(chunk);
    if let Some(tx) = first_tx.take() {
        let _ = tx.send(Ok(()));
    }
}

fn emit_pcm_chunk(
    chunk: Vec<u8>,
    duration_seconds: f64,
    lead: &mut Option<LeadBuffer>,
    job: &StreamJob,
    first_tx: &mut Option<oneshot::Sender<Result<(), SpeechError>>>,
) {
    if let Some(buf) = lead.as_mut() {
        if buf.cut.is_none() {
            buf.release(true, job, first_tx);
        }
    }
    job.push_pcm_chunk(chunk, duration_seconds);
    if let Some(tx) = first_tx.take() {
        let _ = tx.send(Ok(()));
    }
}

fn emit_words(
    words: Vec<SynthesisWord>,
    lead: &mut Option<LeadBuffer>,
    job: &StreamJob,
    first_tx: &mut Option<oneshot::Sender<Result<(), SpeechError>>>,
) {
    if words.is_empty() {
        return;
    }
    if let Some(buf) = lead.as_mut() {
        if let Some(cut) = buf.cut {
            job.push_words(shift_words(&words, buf.from, cut));
        } else {
            buf.words.extend(words);
            buf.release(false, job, first_tx);
        }
        return;
    }
    job.push_words(words);
}

fn emit_levels(levels: Vec<SynthesisLevel>, lead: &mut Option<LeadBuffer>, job: &StreamJob) {
    if levels.is_empty() {
        return;
    }
    if let Some(buf) = lead.as_mut() {
        if let Some(cut) = buf.cut {
            job.push_levels(shift_levels(&levels, cut));
        } else {
            buf.levels.extend(levels);
        }
        return;
    }
    job.push_levels(levels);
}

fn parse_model_id(input: &Value) -> Result<&str, SpeechError> {
    input
        .get("modelId")
        .and_then(Value::as_str)
        .filter(|id| {
            let len = id.encode_utf16().count();
            (1..=160).contains(&len)
        })
        .ok_or(SpeechError::Invalid("invalid_command"))
}

fn join_chunks(chunks: &[Vec<u8>]) -> Vec<u8> {
    let total: usize = chunks.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(total);
    for chunk in chunks {
        out.extend_from_slice(chunk);
    }
    out
}

fn round_ms(seconds: f64) -> f64 {
    (seconds * 1000.0).round() / 1000.0
}

pub(crate) fn speech_levels(pcm: &[i16], rate: u32, start_seconds: f64) -> Vec<SynthesisLevel> {
    let window = ((rate as f64 * READ_ALOUD_LEVEL_INTERVAL_MS) / 1000.0)
        .round()
        .max(1.0) as usize;
    let mut levels = Vec::new();
    let mut start = 0;
    while start < pcm.len() {
        let end = (start + window).min(pcm.len());
        let sum: f64 = pcm[start..end]
            .iter()
            .map(|&s| (s as f64 / 32768.0).powi(2))
            .sum();
        let mean_sq = sum / (end - start) as f64;
        let raw_level = (mean_sq.sqrt() * READ_ALOUD_LEVEL_GAIN).min(1.0);
        let level = if raw_level.is_finite() {
            (raw_level * 100.0).round() / 100.0
        } else {
            0.0
        };
        levels.push(SynthesisLevel {
            seconds: round_ms(start_seconds + (start + end) as f64 / 2.0 / rate as f64),
            level,
        });
        start += window;
    }
    levels
}

const MPEG1_LAYER3_KBPS: [u32; 15] = [
    0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
];
const MPEG2_LAYER3_KBPS: [u32; 15] = [0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160];
const MPEG1_RATES: [u32; 3] = [44100, 48000, 32000];

struct Mp3Frame {
    length: usize,
    seconds: f64,
}

fn frame_at(bytes: &[u8], at: usize) -> Option<Mp3Frame> {
    let sync = *bytes.get(at)?;
    let flags = *bytes.get(at + 1)?;
    let info = *bytes.get(at + 2)?;
    if sync != 0xff || (flags & 0xe0) != 0xe0 {
        return None;
    }
    let version = (flags >> 3) & 3;
    if version == 1 || ((flags >> 1) & 3) != 1 {
        return None;
    }
    let mpeg1 = version == 3;
    let bitrate_idx = (info >> 4) as usize;
    let kbps = *if mpeg1 {
        MPEG1_LAYER3_KBPS.get(bitrate_idx)?
    } else {
        MPEG2_LAYER3_KBPS.get(bitrate_idx)?
    };
    let base = *MPEG1_RATES.get(((info >> 2) & 3) as usize)?;
    if kbps == 0 {
        return None;
    }
    let rate = if mpeg1 {
        base
    } else if version == 2 {
        base / 2
    } else {
        base / 4
    };
    let samples = if mpeg1 { 1152u32 } else { 576u32 };
    let padding = ((info >> 1) & 1) as usize;
    let length = ((samples as u64 / 8) * (kbps as u64) * 1000 / (rate as u64)) as usize + padding;
    Some(Mp3Frame {
        length,
        seconds: samples as f64 / rate as f64,
    })
}

pub(crate) struct Mp3FrameOffset {
    pub(crate) offset: usize,
    pub(crate) seconds: f64,
}

pub(crate) fn mp3_frame_at(bytes: &[u8], seconds: f64) -> Option<Mp3FrameOffset> {
    let mut at = if bytes.len() >= 10 && bytes[0] == 0x49 && bytes[1] == 0x44 && bytes[2] == 0x33 {
        10 + (((bytes[6] as usize) << 21)
            | ((bytes[7] as usize) << 14)
            | ((bytes[8] as usize) << 7)
            | (bytes[9] as usize))
    } else {
        0
    };
    let mut elapsed = 0.0_f64;
    while at + 4 <= bytes.len() {
        let Some(frame) = frame_at(bytes, at) else {
            at += 1;
            continue;
        };
        if at + frame.length > bytes.len() {
            return None;
        }
        if elapsed + frame.seconds > seconds {
            return Some(Mp3FrameOffset {
                offset: at,
                seconds: elapsed,
            });
        }
        elapsed += frame.seconds;
        at += frame.length;
    }
    None
}

pub(crate) struct Mp3Duration {
    carry: Vec<u8>,
    skip: usize,
    started: bool,
    pub(crate) seconds: f64,
}

impl Mp3Duration {
    pub(crate) fn new() -> Self {
        Self {
            carry: Vec::new(),
            skip: 0,
            started: false,
            seconds: 0.0,
        }
    }

    pub(crate) fn push(&mut self, chunk: &[u8]) {
        let mut bytes = Vec::with_capacity(self.carry.len() + chunk.len());
        bytes.extend_from_slice(&self.carry);
        bytes.extend_from_slice(chunk);
        if !self.started {
            if bytes.len() < 10 {
                self.carry = bytes;
                return;
            }
            self.started = true;
            if bytes[0] == 0x49 && bytes[1] == 0x44 && bytes[2] == 0x33 {
                self.skip = 10
                    + (((bytes[6] as usize) << 21)
                        | ((bytes[7] as usize) << 14)
                        | ((bytes[8] as usize) << 7)
                        | (bytes[9] as usize));
            }
        }
        let skipped = self.skip.min(bytes.len());
        self.skip -= skipped;
        let slice = &bytes[skipped..];
        let mut at = 0;
        while at + 4 <= slice.len() {
            let Some(frame) = frame_at(slice, at) else {
                at += 1;
                continue;
            };
            if at + frame.length > slice.len() {
                break;
            }
            self.seconds += frame.seconds;
            at += frame.length;
        }
        self.carry = slice[at..].to_vec();
    }
}

struct AlignedWords {
    text: String,
    byte_offset: usize,
    utf16_offset: usize,
    matching: bool,
    open: Option<SynthesisWord>,
    voiced: bool,
}

impl AlignedWords {
    fn new(text: &str) -> Self {
        Self {
            text: text.to_owned(),
            byte_offset: 0,
            utf16_offset: 0,
            matching: true,
            open: None,
            voiced: false,
        }
    }

    fn close(&mut self, words: &mut Vec<SynthesisWord>) {
        if let Some(word) = self.open.take() {
            if self.voiced {
                words.push(word);
            }
        }
        self.voiced = false;
    }

    fn push(&mut self, alignment: &CharacterAlignment) -> Vec<SynthesisWord> {
        let mut words = Vec::new();
        for (i, character) in alignment.characters.iter().enumerate() {
            if !self.matching {
                break;
            }
            let Some(&start_s) = alignment.character_start_times_seconds.get(i) else {
                self.matching = false;
                self.open = None;
                break;
            };
            let Some(&end_s) = alignment.character_end_times_seconds.get(i) else {
                self.matching = false;
                self.open = None;
                break;
            };
            if !self.text[self.byte_offset..].starts_with(character.as_str()) {
                self.matching = false;
                self.open = None;
                break;
            }
            let char_utf16 = character.encode_utf16().count();
            if !character.is_empty() && character.chars().all(char::is_whitespace) {
                self.close(&mut words);
            } else {
                let start = self.open.as_ref().map_or(self.utf16_offset, |w| w.start);
                let start_seconds = self
                    .open
                    .as_ref()
                    .map_or_else(|| round_ms(start_s), |w| w.start_seconds);
                self.open = Some(SynthesisWord {
                    start,
                    end: self.utf16_offset + char_utf16,
                    start_seconds,
                    end_seconds: round_ms(end_s),
                });
                if end_s > start_s {
                    self.voiced = true;
                }
            }
            self.byte_offset += character.len();
            self.utf16_offset += char_utf16;
        }
        words
    }

    fn end(&mut self) -> Vec<SynthesisWord> {
        let mut words = Vec::new();
        if self.matching && self.byte_offset == self.text.len() {
            self.close(&mut words);
        }
        words
    }
}

/// Splits `text` at sentence ends below `limit` UTF-16 code units; returns `(utf16_start, text)`.
pub(crate) fn split_read_aloud_spans(text: &str, limit: usize) -> Vec<(usize, String)> {
    let mut spans = Vec::new();
    let trimmed_start = text.trim_start();
    let mut utf16_offset = text[..text.len() - trimmed_start.len()]
        .encode_utf16()
        .count();
    let mut rest = trimmed_start.trim_end();

    while rest.encode_utf16().count() > limit {
        // Find the byte index corresponding to `limit` UTF-16 units without splitting a char.
        let mut u16_count = 0usize;
        let mut limit_byte = rest.len();
        for (idx, ch) in rest.char_indices() {
            let next = u16_count + ch.len_utf16();
            if next > limit {
                limit_byte = idx;
                break;
            }
            u16_count = next;
        }
        let part = &rest[..limit_byte];
        let mut split_at = None;
        for (idx, ch) in part.char_indices() {
            if matches!(ch, '.' | '!' | '?' | '。' | '！' | '？') {
                let after = idx + ch.len_utf8();
                match part[after..].chars().next() {
                    None => split_at = Some(after),
                    Some(next_ch) if next_ch.is_whitespace() => {
                        split_at = Some(after + next_ch.len_utf8());
                    }
                    _ => {}
                }
            }
        }
        let at = split_at
            .or_else(|| part.rfind(' '))
            .filter(|&i| i > 0)
            .unwrap_or(limit_byte);
        let piece = rest[..at].trim().to_owned();
        spans.push((utf16_offset, piece));
        let next = &rest[at..];
        let next_trimmed_start = next.trim_start();
        let leading_ws = next.len() - next_trimmed_start.len();
        utf16_offset +=
            rest[..at].encode_utf16().count() + next[..leading_ws].encode_utf16().count();
        rest = next_trimmed_start.trim_end();
    }
    if !rest.is_empty() {
        spans.push((utf16_offset, rest.to_owned()));
    }
    spans
}
