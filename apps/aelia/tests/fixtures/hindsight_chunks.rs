use aelia_domain::MemoryReadBudget;
use std::time::Duration;

pub const BUDGET: MemoryReadBudget = MemoryReadBudget {
    max_items: 3,
    max_bytes: 4_096,
    ..MemoryReadBudget::RECALL
};
pub const ROUNDS: usize = 3;
pub const RECALL_DEADLINE: Duration = Duration::from_secs(3);
pub const INDEX_DEADLINE: Duration = Duration::from_secs(20);

pub struct Source {
    pub key: &'static str,
    pub text: &'static str,
    pub required_text: &'static str,
}

pub const SOURCES: &[Source] = &[
    Source {
        key: "monday-bin",
        text: "Monday inventory log: the Juniper lanterns were placed in bin A17 on the west mezzanine.",
        required_text: "bin A17 on the west mezzanine",
    },
    Source {
        key: "transit-slip",
        text: "The Juniper lantern crate will leave on the Thursday ferry. Imani signed the transit slip.",
        required_text: "Thursday ferry. Imani signed the transit slip",
    },
    Source {
        key: "rafa-report",
        text: "Rafa reported a crack in the Juniper lantern crate's seal. Rafa did not inspect the lamps.",
        required_text: "Rafa reported a crack",
    },
    Source {
        key: "lei-report",
        text: "Lei reported the Juniper lantern crate's seal was unbroken during their inspection.",
        required_text: "crate's seal was unbroken",
    },
    Source {
        key: "radio-spares",
        text: "The Birch radio spare batteries are in cabinet M21. The next radio check is Friday.",
        required_text: "cabinet M21",
    },
];

pub const SUPERSEDED: &str = "monday-bin";
pub const CORRECTION: Source = Source {
    key: "wednesday-bin",
    text: "Wednesday correction: the Juniper lanterns were moved to bin C64 in the east stockroom. The Monday bin is no longer current.",
    required_text: "bin C64 in the east stockroom",
};

pub struct Query {
    pub key: &'static str,
    pub text: &'static str,
    pub initial: &'static [&'static str],
    pub corrected: &'static [&'static str],
}

pub const QUERIES: &[Query] = &[
    Query {
        key: "current-location",
        text: "Where are the Juniper lanterns stored now (bin and room)?",
        initial: &["monday-bin"],
        corrected: &["wednesday-bin"],
    },
    Query {
        key: "transit-authorization",
        text: "Which sailing carries the Juniper lanterns, and who signed the transit slip?",
        initial: &["transit-slip"],
        corrected: &["transit-slip"],
    },
    Query {
        key: "contradictory-reports",
        text: "Compare Rafa's and Lei's reports about the Juniper crate seal. Do they agree?",
        initial: &["rafa-report", "lei-report"],
        corrected: &["rafa-report", "lei-report"],
    },
    Query {
        key: "radio-spares",
        text: "Where should the Birch radio's spare batteries be collected?",
        initial: &["radio-spares"],
        corrected: &["radio-spares"],
    },
    Query {
        key: "out-of-corpus",
        text: "What is the voltage of the motor on the Otter cargo lift?",
        initial: &[],
        corrected: &[],
    },
];
