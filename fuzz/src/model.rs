//! JSON-RPC request model shared by the request targets and the differential runner.
//! Values come mostly from real traffic shapes, with a smaller share of edge and junk values.
//! Each call carries the tier of its least realistic value, and `call_with_expect` also returns
//! what the decoding stage must answer.

use arbitrary::{Result, Unstructured};
use base64::Engine;
use serde_json::{Map, Value, json};

/// How far a generated value is from what real clients send.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Tier {
    Real,
    Edge,
    Junk,
}

/// One generated JSON-RPC call.
#[derive(Clone, Debug)]
pub struct RpcCall {
    pub method: String,
    pub params: Value,
    pub tier: Tier,
}

impl RpcCall {
    /// The request body with the given id.
    pub fn body(&self, id: u64) -> Value {
        json!({"jsonrpc": "2.0", "id": id, "method": self.method, "params": self.params})
    }
}

/// What the param decoding must answer for a call, with every optional method on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expect {
    Ok,
    /// -32602 with a text that starts with `Invalid params: `.
    InvalidParams,
    /// -32602 `` `params` should have at least N argument(s) ``.
    MissingParams(usize),
    /// -32602 `` `params` should be an array ``.
    NotArray,
    /// -32601.
    MethodNotFound,
    /// Edge values: any -32602 or Ok.
    Any,
}

/// Every method Cloudbreak serves.
pub const METHODS: &[&str] = &[
    "getHealth",
    "getSlot",
    "getVersion",
    "getGenesisHash",
    "getVoteAccounts",
    "getSupply",
    "simulateTransaction",
    "getAccountInfo",
    "getBalance",
    "getMultipleAccounts",
    "getProgramAccounts",
    "getTokenAccountsByMint",
    "getTokenAccountBalance",
    "getTokenSupply",
    "getLargestAccounts",
    "getTokenLargestAccounts",
    "getTokenAccountsByOwner",
    "getTokenAccountsByDelegate",
];

/// Names that must answer -32601.
pub const UNKNOWN_METHODS: &[&str] = &[
    "getaccountinfo",
    "getAccountInfo ",
    "",
    "rpc.discover",
    "getBlock",
    "sendTransaction",
    "getLatestBlockhash",
    "getSignaturesForAddress",
    "GetBalance",
];

// Relative weights per method. They are assumptions about the traffic mix.
const METHOD_WEIGHTS: &[(&str, u16)] = &[
    ("getTokenAccountsByOwner", 58),
    ("getProgramAccounts", 76),
    ("getAccountInfo", 20),
    ("getMultipleAccounts", 20),
    ("getTokenAccountsByDelegate", 10),
    ("getTokenAccountsByMint", 8),
    ("getBalance", 8),
    ("simulateTransaction", 8),
    ("getTokenAccountBalance", 6),
    ("getTokenSupply", 6),
    ("getSlot", 6),
    ("getVoteAccounts", 6),
    ("getTokenLargestAccounts", 5),
    ("getLargestAccounts", 4),
    ("getSupply", 4),
    ("getHealth", 3),
    ("getVersion", 3),
    ("getGenesisHash", 3),
];

// ---------------------------------------------------------------------------------------------
// Key pools. All are public: program IDs, mints, sysvars, and addresses from the repo's
// integration-test request files.

pub const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
pub const TOKEN_2022_PROGRAM: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
pub const SYSTEM_PROGRAM: &str = "11111111111111111111111111111111";
pub const STAKE_PROGRAM: &str = "Stake11111111111111111111111111111111111111";
pub const VOTE_PROGRAM: &str = "Vote111111111111111111111111111111111111111";
const ATA_PROGRAM: &str = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL";
const RAYDIUM_AMM: &str = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8";
const WHIRLPOOL: &str = "whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc";
const RAYDIUM_CLMM: &str = "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK";

/// Mints with millions of token accounts.
pub const BIG_MINTS: &[&str] = &[
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
    "So11111111111111111111111111111111111111112",
    "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
    "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
    "2b1kV6DkPAnxd5ixfnxCpjxmKwqjjaYmCZfHsFu24GXo",
];

/// Smaller mints seen in the integration-test bodies.
pub const OTHER_MINTS: &[&str] = &[
    "CASHx9KJUStyftLFWGvEVf59SGeG9sh5FfcnZMVPCASH",
    "2u1tszSeqZ3qBWF3uNGPFc8TzMk2tdiwknnRMWGWjGWH",
    "HVbpJAQGNpkgBaYBZQBR1t7yFdvaYVp2vCQQfKKEN4tM",
    "9QYybdHqCWB53h3bpJ6DY2ojgXavQKKe2yZR66xzDAKh",
    "3N1dRgHjGfXSHoHGEb2tQLjyy5KUGEkNy1tE8Lbjpump",
];

/// Wallet, owner and delegate addresses from the integration-test request files.
pub const WALLETS: &[&str] = &[
    "8fNJhL9JDKb6e9CSaa49x5KU9ut4A73BDS1s5XP87Wpy",
    "3zdGwA9DPWdmHjer2gE4ZTHDjvvzvTovwPJuz6CdXusS",
    "6yFXgdRnLnfiemt4Di4qisWAkVD2UpiyfBrppRJKYpwH",
    "Aycn5ogWNMqXw83TwHk9SrZHuzYcFi3fFk1HQeoS5dYv",
    "GYQsudBpjUfodRmsWf4uWFLFaVaZHi5oguaPj6cRkfog",
    "CTS6X1VWeUWr1tU8cGxAHU5FCmSpc14zq9GD7fwa1QYt",
    "2r78jTeiHds1He28yMefQ3nWYuRDPUuw1LsBBYv9s2nX",
    "57LqN8UiJzpzr9K5ZJNrgeVQmACGKMEGEorCtKBGLdiE",
    "3bZr1DLu12TV1Eg1DkRmcFLkq9kdvcB2pqARgkcWV4oW",
    "Dzo1Wzhk2JuysSYaEyz24XpLP4wnvZEaEEJ38FDc9AKL",
    "5wJeMrUYECGq41fxRESKALVcHnNX26TAWy4W98yULsua",
    "HEfq89k9Rr8fWtTHLz9ZFQrfTUjiLaQoZJQPvTb43GvD",
    "5BUwFW4nRbftYTDMbgxykoFWqWHPzahFSNAaaaJtVKsq",
    "DdzWN4NvhDj8qCzQNhPzYty99eBEWSy1jfbPJozYWL1z",
    "6jQyASEg1RBhH5ihNCs4FaEdbCjyK1V7Cm4FDiXKa72S",
    "8vEKfUJEnHkcWFxbBPsh31wu4h5zypwgR9Ng5QFeuBK7",
    "BoYMsr4fvejfkmffm71TPen1dxiEbJCeWf5eyHoZUhHE",
    "E23xUVCVk6GNbZwBJ2rXs4B92y3GwnWzxoNFnyCtJHTN",
    "58PwtjSDuFHuUkYjH9BYnnQKHfwo9reZhC2zMJv9JPkx",
    "EZjEbaSd1KrTUKHNGhyHj42PxnoK742aGaNNqb9Rcpgu",
];

const SYSVARS: &[&str] = &[
    "SysvarC1ock11111111111111111111111111111111",
    "SysvarRent111111111111111111111111111111111",
    "SysvarEpochSchedu1e111111111111111111111111",
    "SysvarRecentB1ockHashes11111111111111111111",
];

/// Program IDs of the benchmark request files, and other common programs.
pub const OTHER_PROGRAMS: &[&str] = &[
    "jupr81YtYssSyPt8jbnGuiWon5f6x9TcDEFxYe3Bdzi",
    "KLend2g3cP87fffoy8q1mQqGKjrxjC8boSyAYavgmjD",
    "LBUZKhRxPF3XUpBCjp4YzTKgLccjZhTSDM9YuVaPwxo",
    "PERPHjGBqRHArX4DySjwM6UJHiR3sWAatqfdBS2qQJu",
    "SHARKobtfF1bHhxD2eqftjHBdVSCbKo9JtgK71FhELP",
    "ExponentnaRg3CQbW6dqQNZKXp7gtZ9DGMp1cwC4HAS7",
    "cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG",
    "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s",
    "pytS9TjG1qyAZypk7n8rw8gfW9sUaqqYyMhJQ4E7JCQ",
    "dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN",
    "CoREENxT6tW1HoK8ypY1SxRMZTcVPm7R94rH4PZNhX7d",
    "3parcLrT7WnXAcyPfkCz49oofuuf2guUKkjuFkAhZW8Y",
    "mmm3XBJg5gk8XJxEKBvdgptZz6SgK4tXvn36sodowMc",
    "GovaE4iu227srtG2s3tZzB4RmWBzw8sTwrCLZz7kN7rY",
    "voTpe3tHQ7AjQHMapgSue2HJFAh2cGsdokqN3XqmVSj",
    "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA",
    "MErKy6nZVoVAkryxAejJz2juifQ4ArgLgHmaJCQkU7N",
    "SMPLVC8MxZ5Bf5EfF7PaMiTCxoBAcmkbM2vkrvMK8ho",
    "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P",
    "LanMV9sAd7wArD4vJFi2qDdfnVhFxYSUg6eADduJ3uj",
    "namesLPneVptA9Z5rqUDD9tMTWEJwofgaYwp8cawRkX",
    "AddressLookupTab1e1111111111111111111111111",
    "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4",
    RAYDIUM_AMM,
    WHIRLPOOL,
    RAYDIUM_CLMM,
    "Config1111111111111111111111111111111111111",
    "BPFLoaderUpgradeab1e11111111111111111111111",
];

/// Programs where a gPA without a selective filter returns a huge answer.
pub const HUGE_PROGRAMS: &[&str] = &[
    TOKEN_PROGRAM,
    TOKEN_2022_PROGRAM,
    SYSTEM_PROGRAM,
    STAKE_PROGRAM,
    VOTE_PROGRAM,
];

// ---------------------------------------------------------------------------------------------
// Generator state.

#[derive(Clone, Copy, PartialEq, Eq)]
enum Ty {
    Str,
    Num,
    Bool,
    Enum,
    Obj,
    Arr,
}

struct Gen<'a, 'b> {
    u: &'a mut Unstructured<'b>,
    call_tier: Tier,
    used: Tier,
    strict_junk: bool,
}

impl<'b> Gen<'_, 'b> {
    fn chance(&mut self, percent: u8) -> Result<bool> {
        crate::chance(self.u, percent)
    }

    fn pick<T: Copy>(&mut self, pool: &[T]) -> Result<T> {
        crate::pick(self.u, pool)
    }

    fn pick_v(&mut self, pool: &[Value]) -> Result<Value> {
        Ok(self.u.choose(pool)?.clone())
    }

    /// Weighted pick; exhausted input returns the first entry.
    fn weighted<T: Copy>(&mut self, table: &[(u16, T)]) -> Result<T> {
        let total: u32 = table.iter().map(|(w, _)| u32::from(*w)).sum();
        let mut roll = self.u.int_in_range(0..=total - 1)?;
        for (w, v) in table {
            if roll < u32::from(*w) {
                return Ok(*v);
            }
            roll -= u32::from(*w);
        }
        Ok(table[0].1)
    }

    /// The tier of one leaf value, bounded by the call's tier.
    fn leaf(&mut self) -> Result<Tier> {
        let t = match self.call_tier {
            Tier::Real => Tier::Real,
            Tier::Edge => {
                if self.chance(35)? {
                    Tier::Edge
                } else {
                    Tier::Real
                }
            }
            Tier::Junk => match self.u.int_in_range(0..=99u8)? {
                0..=29 => Tier::Junk,
                30..=44 => Tier::Edge,
                _ => Tier::Real,
            },
        };
        Ok(t)
    }

    fn mark(&mut self, t: Tier) {
        self.used = self.used.max(t);
    }

    /// A wrong-typed value for a field of type `ty`. `strict` says the decoder rejects it.
    fn junk(&mut self, ty: Ty, strict: bool) -> Result<Value> {
        self.mark(Tier::Junk);
        self.strict_junk |= strict;
        let pool: &[fn() -> Value] = match ty {
            Ty::Str => &[
                || json!(7),
                || json!(true),
                || json!([]),
                || json!({}),
                || json!(-1),
            ],
            Ty::Num => &[
                || json!("8"),
                || json!(-1),
                || json!(1.5),
                || json!(true),
                || json!([]),
                || json!({}),
                || json!(""),
            ],
            Ty::Bool => &[
                || json!("true"),
                || json!(1),
                || json!([]),
                || json!({}),
                || json!(0),
            ],
            Ty::Enum => &[
                || json!(5),
                || json!(true),
                || json!([]),
                || json!({}),
                || json!(1.5),
            ],
            Ty::Obj => &[|| json!("x"), || json!(5), || json!(true), || json!([])],
            Ty::Arr => &[|| json!("x"), || json!(5), || json!(true), || json!({})],
        };
        Ok(self.pick(pool)?())
    }

    fn synthetic_key(&mut self) -> Result<String> {
        let bytes: [u8; 32] = self.u.arbitrary()?;
        Ok(bs58::encode(bytes).into_string())
    }

    // --- pubkeys ------------------------------------------------------------------------------

    fn key_string_edge(&mut self) -> Result<String> {
        self.mark(Tier::Edge);
        let valid = self.pick(WALLETS)?.to_string();
        let i = self.u.int_in_range(0..=13u8)?;
        Ok(match i {
            0 => String::new(),
            1 => "1".into(),
            2 => "1".repeat(31),
            3 => "1".repeat(32),
            4 => "1".repeat(33),
            5 => format!("{valid}1"),
            6 => format!("{valid} "),
            7 => format!("{valid}\n"),
            8 => valid.replacen(&valid[..1], "0", 1),
            9 => valid.replacen(&valid[..1], "l", 1),
            10 => valid.replacen(&valid[..1], "\u{0410}", 1),
            11 => hex(&bs58::decode(&valid).into_vec().unwrap_or_default()),
            12 => base64::engine::general_purpose::STANDARD
                .encode(bs58::decode(&valid).into_vec().unwrap_or_default()),
            _ => "z".repeat(4096),
        })
    }

    /// A pubkey param or field: `real` gives the Real-tier key.
    fn key_with(&mut self, real: impl FnOnce(&mut Self) -> Result<String>) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => Value::String(real(self)?),
            Tier::Edge => Value::String(self.key_string_edge()?),
            Tier::Junk => self.junk(Ty::Str, true)?,
        })
    }

    fn wallet(&mut self) -> Result<String> {
        if self.chance(50)? {
            Ok(self.pick(WALLETS)?.to_string())
        } else {
            self.synthetic_key()
        }
    }

    fn mint(&mut self) -> Result<String> {
        Ok(match self.u.int_in_range(0..=9u8)? {
            0..=4 => self.pick(BIG_MINTS)?.to_string(),
            5..=6 => self.pick(OTHER_MINTS)?.to_string(),
            _ => self.synthetic_key()?,
        })
    }

    fn any_account_key(&mut self) -> Result<String> {
        Ok(match self.u.int_in_range(0..=9u8)? {
            0..=3 => self.wallet()?,
            4..=5 => self.mint()?,
            6 => self.pick(SYSVARS)?.to_string(),
            7 => self.pick(OTHER_PROGRAMS)?.to_string(),
            8 => self
                .pick(&[TOKEN_PROGRAM, TOKEN_2022_PROGRAM, SYSTEM_PROGRAM])?
                .to_string(),
            _ => self.synthetic_key()?,
        })
    }

    // --- shared config fields -----------------------------------------------------------------

    /// Adds `key` to `obj`: absent, `null` (when `nullable`), or a value from `value`.
    fn field(
        &mut self,
        obj: &mut Map<String, Value>,
        key: &str,
        present_pct: u8,
        nullable: bool,
        value: impl FnOnce(&mut Self) -> Result<Value>,
    ) -> Result<()> {
        if !self.chance(present_pct)? {
            return Ok(());
        }
        if nullable && self.chance(15)? {
            obj.insert(key.into(), Value::Null);
            return Ok(());
        }
        let v = value(self)?;
        obj.insert(key.into(), v);
        Ok(())
    }

    /// A string-enum value: `real` weighted, `edge` strings, or junk.
    fn enum_value(&mut self, real: &[(u16, &str)], edge: &[&str], strict: bool) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => Value::String(self.weighted(real)?.into()),
            Tier::Edge => {
                self.mark(Tier::Edge);
                Value::String(self.pick(edge)?.into())
            }
            Tier::Junk => self.junk(Ty::Enum, strict)?,
        })
    }

    /// `flattened`: the commitment sits in a flattened `Option<CommitmentConfig>`, which
    /// turns a bad value into `None` instead of an error.
    fn commitment(&mut self, flattened: bool) -> Result<Value> {
        self.enum_value(
            &[(60, "confirmed"), (25, "finalized"), (12, "processed")],
            &[
                "recent",
                "max",
                "root",
                "single",
                "singleGossip",
                "Confirmed",
                "",
            ],
            !flattened,
        )
    }

    fn account_encoding(&mut self, json_parsed_bias: bool) -> Result<Value> {
        let real: &[(u16, &str)] = if json_parsed_bias {
            &[(85, "jsonParsed"), (15, "base64")]
        } else {
            &[
                (45, "base64"),
                (35, "jsonParsed"),
                (8, "base64+zstd"),
                (4, "base58"),
                (3, "binary"),
            ]
        };
        self.enum_value(
            real,
            &["Base64", "base64+lz4", "json", "BASE64", "base64zstd"],
            true,
        )
    }

    fn u64_value(&mut self, real: impl FnOnce(&mut Self) -> Result<u64>) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => json!(real(self)?),
            Tier::Edge => {
                self.mark(Tier::Edge);
                json!(self.pick(U64_EDGES)?)
            }
            Tier::Junk => self.junk(Ty::Num, true)?,
        })
    }

    fn min_context_slot(&mut self) -> Result<Value> {
        self.u64_value(|g| g.u.int_in_range(1..=300_000_000u64))
    }

    fn bool_value(&mut self, real_true_pct: u8) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real | Tier::Edge => json!(self.chance(real_true_pct)?),
            Tier::Junk => self.junk(Ty::Bool, true)?,
        })
    }

    fn data_slice(&mut self) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => {
                let (offset, length) = self.weighted(&[
                    (40, (0usize, 0usize)),
                    (10, (0, 32)),
                    (10, (32, 32)),
                    (8, (64, 8)),
                    (8, (0, 8)),
                    (8, (8, 32)),
                    (4, (44, 1)),
                    (6, (0, 82)),
                    (6, (0, 165)),
                ])?;
                json!({"offset": offset, "length": length})
            }
            Tier::Edge => {
                self.mark(Tier::Edge);
                let (offset, length) = self.pick(&[
                    (0usize, 128usize),
                    (0, 129),
                    (72, 128),
                    (usize::MAX, usize::MAX),
                    (10_485_760, 1),
                    (100_000, 0),
                ])?;
                json!({"offset": offset, "length": length})
            }
            Tier::Junk => {
                if self.chance(50)? {
                    self.junk(Ty::Obj, true)?
                } else {
                    let bad = self.junk(Ty::Num, true)?;
                    json!({"offset": bad, "length": 0})
                }
            }
        })
    }

    /// `encoding`, `dataSlice`, `commitment`, `minContextSlot`.
    fn account_config_fields(
        &mut self,
        obj: &mut Map<String, Value>,
        json_parsed_bias: bool,
    ) -> Result<()> {
        self.field(obj, "encoding", 80, true, |g| {
            g.account_encoding(json_parsed_bias)
        })?;
        self.field(obj, "dataSlice", 25, true, |g| g.data_slice())?;
        self.field(obj, "commitment", 70, true, |g| g.commitment(true))?;
        self.field(obj, "minContextSlot", 20, true, |g| g.min_context_slot())
    }

    fn snap(&self) -> (Tier, bool) {
        (self.used, self.strict_junk)
    }

    /// Pushes the config with `pct` chance; a dropped config does not count toward the tier.
    fn push_config(
        &mut self,
        params: &mut Vec<Value>,
        obj: Map<String, Value>,
        pct: u8,
        snap: (Tier, bool),
    ) -> Result<()> {
        if self.chance(pct)? {
            params.push(self.config_or_junk(obj)?);
        } else {
            (self.used, self.strict_junk) = snap;
        }
        Ok(())
    }

    /// A config object, or a junk value in its place.
    fn config_or_junk(&mut self, obj: Map<String, Value>) -> Result<Value> {
        if self.call_tier == Tier::Junk && self.chance(10)? {
            return self.junk(Ty::Obj, true);
        }
        Ok(Value::Object(obj))
    }

    // --- gPA filters --------------------------------------------------------------------------

    fn offset_value(&mut self, real: usize) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => json!(real),
            Tier::Edge => {
                self.mark(Tier::Edge);
                json!(self.pick(OFFSET_EDGES)?)
            }
            Tier::Junk => self.junk(Ty::Num, true)?,
        })
    }

    /// Memcmp bytes as the client encodes them.
    fn memcmp(&mut self, offset: usize, bytes: &[u8]) -> Result<Value> {
        let offset = self.offset_value(offset)?;
        let mut m = Map::new();
        m.insert("offset".into(), offset);
        match self.leaf()? {
            Tier::Real => {
                let enc = self.weighted(&[(55, 0u8), (20, 1), (10, 2), (7, 3), (3, 4)])?;
                match enc {
                    0 | 1 => {
                        m.insert("bytes".into(), json!(bs58::encode(bytes).into_string()));
                        if enc == 0 {
                            m.insert("encoding".into(), json!("base58"));
                        }
                    }
                    2 => {
                        let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
                        m.insert("bytes".into(), json!(b64));
                        m.insert("encoding".into(), json!("base64"));
                    }
                    3 => {
                        m.insert("bytes".into(), json!(bytes));
                        m.insert("encoding".into(), json!("bytes"));
                    }
                    _ => {
                        m.insert("bytes".into(), json!(bytes));
                        m.insert("encoding".into(), Value::Null);
                    }
                }
            }
            Tier::Edge => {
                self.mark(Tier::Edge);
                let len = self.pick(&[0usize, 1, 31, 33, 127, 128, 129])?;
                let mut raw = vec![0u8; len];
                self.u.fill_buffer(&mut raw)?;
                let (bytes, enc): (Value, Value) = match self.u.int_in_range(0..=9u8)? {
                    0 => (json!(bs58::encode(&raw).into_string()), json!("base58")),
                    1 => (json!("1".repeat(175)), json!("base58")),
                    2 => (json!("2".repeat(176)), Value::Null),
                    3 => (json!("A".repeat(172)), json!("base64")),
                    4 => (json!("A".repeat(176)), json!("base64")),
                    5 => (json!("AAA"), json!("base64")),
                    6 => (json!("0OIl"), json!("base58")),
                    7 => (json!(raw), json!("bytes")),
                    8 => (json!(bs58::encode(&raw).into_string()), json!("hex")),
                    _ => (
                        json!(base64::engine::general_purpose::URL_SAFE.encode(&raw)),
                        json!("base64"),
                    ),
                };
                m.insert("bytes".into(), bytes);
                if !enc.is_null() {
                    m.insert("encoding".into(), enc);
                }
            }
            Tier::Junk => {
                let bad =
                    self.pick_v(&[json!(5), json!({}), json!([256]), json!([-1]), json!(true)])?;
                self.mark(Tier::Junk);
                self.strict_junk = true;
                m.insert("bytes".into(), bad);
            }
        }
        Ok(json!({ "memcmp": m }))
    }

    fn data_size(&mut self, real: u64) -> Result<Value> {
        let v = match self.leaf()? {
            Tier::Real => json!(real),
            Tier::Edge => {
                self.mark(Tier::Edge);
                json!(self.pick(&[
                    0u64,
                    1,
                    127,
                    128,
                    129,
                    355,
                    10_485_760,
                    i32::MAX as u64,
                    i64::MAX as u64,
                    u64::MAX
                ])?)
            }
            Tier::Junk => self.junk(Ty::Num, true)?,
        };
        Ok(json!({ "dataSize": v }))
    }

    fn token_account_state(&mut self) -> Result<Value> {
        Ok(if self.chance(70)? {
            json!("tokenAccountState")
        } else {
            json!({"tokenAccountState": null})
        })
    }

    fn value_cmp(&mut self) -> Result<Value> {
        let offset = self.pick(&[0usize, 8, 32, 40, 64, 72, 108, 165])?;
        let offset = self.offset_value(offset)?;
        let vt = self.enum_value(
            &[
                (40, "U64"),
                (20, "U8"),
                (15, "U32"),
                (15, "U16"),
                (10, "U128"),
            ],
            &["u64", "U256", "I64"],
            true,
        )?;
        let cmp = self.enum_value(
            &[
                (30, "Eq"),
                (20, "Gt"),
                (15, "Ge"),
                (15, "Lt"),
                (10, "Le"),
                (10, "Ne"),
            ],
            &["eq", "EQ", "Gte"],
            true,
        )?;
        let constant = match self.leaf()? {
            Tier::Real => json!(self.pick(&[
                "0",
                "1",
                "100",
                "1000000",
                "1000000000",
                "18446744073709551615"
            ])?),
            Tier::Edge => {
                self.mark(Tier::Edge);
                json!(self.pick(&[
                    "-1",
                    "256",
                    "340282366920938463463374607431768211455",
                    "+1",
                    " 1",
                    "",
                    "1e3"
                ])?)
            }
            Tier::Junk => self.junk(Ty::Str, true)?,
        };
        Ok(json!({"valueCmp": {
            "left": {"Mem": {"offset": offset, "value_type": vt}},
            "comparator": cmp,
            "right": {"Constant": constant},
        }}))
    }

    fn key_bytes(&mut self, real_pool: &[&str]) -> Result<Vec<u8>> {
        let s = if self.chance(50)? {
            self.pick(real_pool)?.to_string()
        } else {
            self.synthetic_key()?
        };
        Ok(bs58::decode(s).into_vec().expect("pool keys are base58"))
    }

    fn discriminator(&mut self) -> Result<Vec<u8>> {
        let d: [u8; 8] = self.u.arbitrary()?;
        Ok(d.to_vec())
    }

    /// Filters for a program family. `token`: the program is Token or Token-2022.
    fn filters(&mut self, program: &str, token: bool) -> Result<Vec<Value>> {
        let mut f = Vec::new();
        if token {
            match self.weighted(&[(55, 0u8), (30, 1), (15, 2)])? {
                0 => {
                    if program == TOKEN_PROGRAM || self.chance(30)? {
                        f.push(self.data_size(165)?);
                    }
                    let owner = self.key_bytes(WALLETS)?;
                    f.push(self.memcmp(32, &owner)?);
                    if self.chance(20)? {
                        f.push(self.token_account_state()?);
                    }
                }
                1 => {
                    f.push(self.data_size(165)?);
                    let mint = self.key_bytes(BIG_MINTS)?;
                    f.push(self.memcmp(0, &mint)?);
                    if self.chance(15)? {
                        let owner = self.key_bytes(WALLETS)?;
                        let n = self.u.int_in_range(1..=31usize)?;
                        f.push(self.memcmp(32, &owner[..n])?);
                    }
                }
                _ => {
                    if self.chance(50)? {
                        f.push(self.memcmp(72, &[1, 0, 0, 0])?);
                    }
                    let delegate = self.key_bytes(WALLETS)?;
                    f.push(self.memcmp(76, &delegate)?);
                }
            }
        } else {
            match program {
                STAKE_PROGRAM => {
                    f.push(self.data_size(200)?);
                    let off = self.pick(&[12usize, 44])?;
                    let key = self.key_bytes(WALLETS)?;
                    f.push(self.memcmp(off, &key)?);
                }
                VOTE_PROGRAM => {
                    let key = self.key_bytes(WALLETS)?;
                    f.push(self.memcmp(4, &key)?);
                    if self.chance(50)? {
                        f.push(self.data_size(3762)?);
                    }
                }
                RAYDIUM_AMM | WHIRLPOOL | RAYDIUM_CLMM => {
                    let (size, offs): (u64, &[usize]) = match program {
                        RAYDIUM_AMM => (752, &[400, 432]),
                        WHIRLPOOL => (653, &[101, 181]),
                        _ => (1544, &[73, 105]),
                    };
                    f.push(self.data_size(size)?);
                    let off = self.pick(offs)?;
                    let mint = self.key_bytes(OTHER_MINTS)?;
                    f.push(self.memcmp(off, &mint)?);
                }
                _ => match self.weighted(&[(55, 0u8), (25, 1), (20, 2)])? {
                    0 => {
                        let d = self.discriminator()?;
                        f.push(self.memcmp(0, &d)?);
                        let off = self.pick(&[8usize, 40, 72])?;
                        let key = self.key_bytes(WALLETS)?;
                        f.push(self.memcmp(off, &key)?);
                        if self.chance(25)? {
                            let size = self.pick(DATA_SIZES)?;
                            f.push(self.data_size(size)?);
                        }
                    }
                    1 => {
                        // Benchmark shapes: a short tag at a small offset, then a key.
                        let tag_off = self.pick(&[1usize, 2, 4, 0])?;
                        let n = self.pick(&[1usize, 7, 8])?;
                        let mut tag = vec![0u8; n];
                        self.u.fill_buffer(&mut tag)?;
                        f.push(self.memcmp(tag_off, &tag)?);
                        let off = self.pick(BENCH_OFFSETS)?;
                        let key = self.key_bytes(WALLETS)?;
                        f.push(self.memcmp(off, &key)?);
                    }
                    _ => {
                        let n = self.weighted(&[(85, 1usize), (10, 0), (3, 2), (2, 3)])?;
                        for _ in 0..n {
                            match self.u.int_in_range(0..=9u8)? {
                                0..=5 => {
                                    let off = self.pick(BENCH_OFFSETS)?;
                                    let len = self.pick(&[1usize, 8, 32])?;
                                    let mut b = vec![0u8; len];
                                    self.u.fill_buffer(&mut b)?;
                                    f.push(self.memcmp(off, &b)?);
                                }
                                6..=8 => {
                                    let size = self.pick(DATA_SIZES)?;
                                    f.push(self.data_size(size)?);
                                }
                                _ => f.push(self.value_cmp()?),
                            }
                        }
                    }
                },
            }
            if self.chance(3)? {
                f.push(self.value_cmp()?);
            }
        }
        // Edge: filter counts past Agave's limit of 4.
        if self.call_tier != Tier::Real && self.chance(10)? {
            self.mark(Tier::Edge);
            let extra = self.u.int_in_range(3..=64usize)?;
            for _ in 0..extra {
                let size = self.pick(DATA_SIZES)?;
                f.push(json!({ "dataSize": size }));
            }
        }
        if self.call_tier == Tier::Junk && self.chance(15)? {
            self.mark(Tier::Junk);
            self.strict_junk = true;
            f.push(self.pick_v(&[
                json!({"bogus": 1}),
                json!("memcmp"),
                json!(5),
                json!({"memcmp": {}}),
            ])?);
        }
        Ok(f)
    }

    // --- methods ------------------------------------------------------------------------------

    fn gpa(&mut self) -> Result<Vec<Value>> {
        let token = self.chance(26)?;
        let program = if token {
            if self.chance(75)? {
                TOKEN_PROGRAM
            } else {
                TOKEN_2022_PROGRAM
            }
            .to_string()
        } else {
            match self.u.int_in_range(0..=19u8)? {
                0 => STAKE_PROGRAM.into(),
                1 => VOTE_PROGRAM.into(),
                2 => SYSTEM_PROGRAM.into(),
                3..=17 => self.pick(OTHER_PROGRAMS)?.into(),
                _ => self.synthetic_key()?,
            }
        };
        let program_v = {
            let p = program.clone();
            self.key_with(|_| Ok(p))?
        };
        let mut obj = Map::new();
        self.field(&mut obj, "filters", 90, true, |g| {
            Ok(match g.leaf()? {
                Tier::Junk => g.junk(Ty::Arr, true)?,
                _ => Value::Array(g.filters(&program, token)?),
            })
        })?;
        self.field(&mut obj, "encoding", 85, true, |g| {
            g.account_encoding(token)
        })?;
        self.field(&mut obj, "dataSlice", 20, true, |g| g.data_slice())?;
        self.field(&mut obj, "commitment", 75, true, |g| g.commitment(true))?;
        self.field(&mut obj, "minContextSlot", 15, true, |g| {
            g.min_context_slot()
        })?;
        self.field(&mut obj, "withContext", 20, true, |g| g.bool_value(50))?;
        self.field(&mut obj, "sortResults", 10, true, |g| g.bool_value(50))?;
        if self.call_tier != Tier::Real && self.chance(5)? {
            obj.insert("changedSinceSlot".into(), json!(1));
        }
        let cfg = self.config_or_junk(obj)?;
        Ok(vec![program_v, cfg])
    }

    fn token_filter(&mut self, delegate: bool) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => {
                if self.chance(60)? {
                    let p = if self.chance(80)? {
                        TOKEN_PROGRAM
                    } else {
                        TOKEN_2022_PROGRAM
                    };
                    json!({ "programId": p })
                } else {
                    let m = if delegate {
                        self.pick(OTHER_MINTS)?.to_string()
                    } else {
                        self.mint()?
                    };
                    json!({ "mint": m })
                }
            }
            Tier::Edge => {
                self.mark(Tier::Edge);
                match self.u.int_in_range(0..=4u8)? {
                    0 => json!({ "mint": SYSTEM_PROGRAM }),
                    1 => json!({ "programId": STAKE_PROGRAM }),
                    2 => json!({ "programId": ATA_PROGRAM }),
                    3 => json!({ "mint": self.key_string_edge()? }),
                    _ => json!({ "programId": self.synthetic_key()? }),
                }
            }
            Tier::Junk => {
                self.mark(Tier::Junk);
                self.strict_junk = true;
                self.pick_v(&[
                    json!({}),
                    json!({"mint": TOKEN_PROGRAM, "programId": TOKEN_PROGRAM}),
                    json!({"ProgramId": TOKEN_PROGRAM}),
                    json!({"program_id": TOKEN_PROGRAM}),
                    json!({"mint": 5}),
                    json!(5),
                ])?
            }
        })
    }

    fn token_owner_like(&mut self, delegate: bool) -> Result<Vec<Value>> {
        let key = self.key_with(|g| g.wallet())?;
        let filter = self.token_filter(delegate)?;
        let snap = self.snap();
        let mut obj = Map::new();
        self.account_config_fields(&mut obj, true)?;
        if self.call_tier != Tier::Real && self.chance(5)? {
            obj.insert("withContext".into(), json!(true));
        }
        let mut params = vec![key, filter];
        self.push_config(&mut params, obj, 85, snap)?;
        Ok(params)
    }

    fn gtabm(&mut self) -> Result<Vec<Value>> {
        let mint = self.key_with(|g| g.mint())?;
        let snap = self.snap();
        let mut obj = Map::new();
        self.account_config_fields(&mut obj, true)?;
        self.field(&mut obj, "programId", 30, true, |g| {
            Ok(match g.leaf()? {
                Tier::Real => json!(if g.chance(67)? {
                    TOKEN_2022_PROGRAM
                } else {
                    TOKEN_PROGRAM
                }),
                Tier::Edge => {
                    g.mark(Tier::Edge);
                    json!(g.pick(&[
                        SYSTEM_PROGRAM,
                        ATA_PROGRAM,
                        "1111111111111111111111111111111111111111111111"
                    ])?)
                }
                Tier::Junk => g.junk(Ty::Str, true)?,
            })
        })?;
        let mut params = vec![mint];
        self.push_config(&mut params, obj, 85, snap)?;
        Ok(params)
    }

    fn account_info(&mut self) -> Result<Vec<Value>> {
        let key = self.key_with(|g| g.any_account_key())?;
        let snap = self.snap();
        let mut obj = Map::new();
        self.account_config_fields(&mut obj, false)?;
        let mut params = vec![key];
        self.push_config(&mut params, obj, 80, snap)?;
        Ok(params)
    }

    fn multiple_accounts(&mut self) -> Result<Vec<Value>> {
        let keys = match self.leaf()? {
            Tier::Real => {
                let n = self.weighted(&[(60, 0u8), (25, 1), (5, 2)])?;
                let n = match n {
                    0 => self.u.int_in_range(1..=40usize)?,
                    1 => 100,
                    _ => 0,
                };
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    v.push(Value::String(self.any_account_key()?));
                }
                Value::Array(v)
            }
            Tier::Edge => {
                self.mark(Tier::Edge);
                let n = self.pick(&[101usize, 1000, 2])?;
                let k = self.any_account_key()?;
                let mut v: Vec<Value> = (0..n).map(|_| Value::String(k.clone())).collect();
                if self.chance(50)? {
                    let bad = self.key_string_edge()?;
                    v.push(Value::String(bad));
                }
                Value::Array(v)
            }
            Tier::Junk => {
                if self.chance(50)? {
                    self.junk(Ty::Arr, true)?
                } else {
                    let bad = self.junk(Ty::Str, true)?;
                    json!([self.any_account_key()?, bad])
                }
            }
        };
        let snap = self.snap();
        let mut obj = Map::new();
        self.account_config_fields(&mut obj, false)?;
        let mut params = vec![keys];
        self.push_config(&mut params, obj, 80, snap)?;
        Ok(params)
    }

    fn balance(&mut self) -> Result<Vec<Value>> {
        let key = self.key_with(|g| g.any_account_key())?;
        let snap = self.snap();
        let mut obj = Map::new();
        self.field(&mut obj, "commitment", 70, true, |g| g.commitment(true))?;
        self.field(&mut obj, "minContextSlot", 20, true, |g| {
            g.min_context_slot()
        })?;
        let mut params = vec![key];
        self.push_config(&mut params, obj, 70, snap)?;
        Ok(params)
    }

    /// A bare `CommitmentConfig` param, as getTokenAccountBalance, getTokenSupply and
    /// getTokenLargestAccounts take it.
    fn commitment_config(&mut self) -> Result<Value> {
        Ok(match self.leaf()? {
            Tier::Real => json!({ "commitment": self.commitment(false)? }),
            Tier::Edge => {
                self.mark(Tier::Edge);
                self.pick_v(&[
                    json!({}),
                    json!("confirmed"),
                    json!({"commitment": "confirmed", "minContextSlot": 1}),
                    json!({"commitment": "recent"}),
                ])?
            }
            Tier::Junk => {
                if self.chance(50)? {
                    self.junk(Ty::Obj, true)?
                } else {
                    let bad = self.junk(Ty::Enum, true)?;
                    json!({ "commitment": bad })
                }
            }
        })
    }

    fn key_and_commitment(&mut self, key: fn(&mut Self) -> Result<String>) -> Result<Vec<Value>> {
        let k = self.key_with(key)?;
        let mut params = vec![k];
        if self.chance(70)? {
            params.push(self.commitment_config()?);
        }
        Ok(params)
    }

    fn largest_accounts(&mut self) -> Result<Vec<Value>> {
        let snap = self.snap();
        let mut obj = Map::new();
        self.field(&mut obj, "commitment", 60, true, |g| g.commitment(true))?;
        self.field(&mut obj, "filter", 60, true, |g| {
            g.enum_value(
                &[(60, "circulating"), (40, "nonCirculating")],
                &["Circulating", "all", "non_circulating"],
                true,
            )
        })?;
        self.field(&mut obj, "sortResults", 20, true, |g| g.bool_value(50))?;
        let mut params = vec![];
        self.push_config(&mut params, obj, 80, snap)?;
        Ok(params)
    }

    fn slot(&mut self) -> Result<Vec<Value>> {
        let snap = self.snap();
        let mut obj = Map::new();
        self.field(&mut obj, "commitment", 80, true, |g| g.commitment(true))?;
        self.field(&mut obj, "minContextSlot", 25, true, |g| {
            g.min_context_slot()
        })?;
        let mut params = vec![];
        self.push_config(&mut params, obj, 70, snap)?;
        Ok(params)
    }

    fn vote_accounts(&mut self) -> Result<Vec<Value>> {
        let snap = self.snap();
        let mut obj = Map::new();
        self.field(&mut obj, "commitment", 60, true, |g| g.commitment(false))?;
        self.field(&mut obj, "votePubkey", 25, true, |g| {
            g.key_with(|g| g.wallet())
        })?;
        self.field(&mut obj, "keepUnstakedDelinquents", 25, true, |g| {
            g.bool_value(50)
        })?;
        self.field(&mut obj, "delinquentSlotDistance", 25, true, |g| {
            Ok(match g.leaf()? {
                Tier::Real => json!(128),
                Tier::Edge => {
                    g.mark(Tier::Edge);
                    json!(g.pick(&[0u64, 1, 127, 129, u64::MAX])?)
                }
                Tier::Junk => g.junk(Ty::Num, true)?,
            })
        })?;
        let mut params = vec![];
        self.push_config(&mut params, obj, 70, snap)?;
        Ok(params)
    }

    fn supply(&mut self) -> Result<Vec<Value>> {
        let snap = self.snap();
        let mut obj = Map::new();
        self.field(&mut obj, "commitment", 60, true, |g| g.commitment(true))?;
        self.field(
            &mut obj,
            "excludeNonCirculatingAccountsList",
            70,
            false,
            |g| g.bool_value(70),
        )?;
        let mut params = vec![];
        self.push_config(&mut params, obj, 75, snap)?;
        Ok(params)
    }

    fn simulate(&mut self) -> Result<Vec<Value>> {
        let base58 = self.chance(20)?;
        let tx = match self.leaf()? {
            Tier::Real => {
                let payer: [u8; 32] = self.u.arbitrary()?;
                let to: [u8; 32] = self.u.arbitrary()?;
                let lamports = self.u.int_in_range(1..=1_000_000_000u64)?;
                let wire = transfer_tx(payer, to, lamports);
                if base58 {
                    bs58::encode(wire).into_string()
                } else {
                    base64::engine::general_purpose::STANDARD.encode(wire)
                }
            }
            Tier::Edge => {
                self.mark(Tier::Edge);
                self.pick(&["", "AA==", "!!!", "AQ"])?.to_string()
            }
            Tier::Junk => {
                let v = self.junk(Ty::Str, true)?;
                return Ok(vec![v]);
            }
        };
        let snap = self.snap();
        let mut obj = Map::new();
        self.field(&mut obj, "sigVerify", 50, false, |g| g.bool_value(10))?;
        self.field(&mut obj, "replaceRecentBlockhash", 60, false, |g| {
            g.bool_value(90)
        })?;
        self.field(&mut obj, "commitment", 50, true, |g| g.commitment(true))?;
        let enc_real: &[(u16, &str)] = if base58 {
            &[(1, "base58")]
        } else {
            &[(1, "base64")]
        };
        self.field(&mut obj, "encoding", 80, true, |g| {
            g.enum_value(enc_real, &["json", "jsonParsed", "binary", "Base64"], true)
        })?;
        self.field(&mut obj, "accounts", 30, true, |g| {
            Ok(match g.leaf()? {
                Tier::Junk => g.junk(Ty::Obj, true)?,
                _ => {
                    let mut a = Map::new();
                    g.field(&mut a, "encoding", 80, true, |g| {
                        g.enum_value(
                            &[(60, "base64"), (25, "base64+zstd"), (15, "jsonParsed")],
                            &["base58", "binary", "json"],
                            true,
                        )
                    })?;
                    let addresses = match g.leaf()? {
                        Tier::Real => {
                            let n = g.u.int_in_range(0..=4usize)?;
                            let mut v = Vec::new();
                            for _ in 0..n {
                                v.push(Value::String(g.wallet()?));
                            }
                            Value::Array(v)
                        }
                        Tier::Edge => {
                            g.mark(Tier::Edge);
                            let k = g.wallet()?;
                            let bad = g.key_string_edge()?;
                            json!([k.clone(), k, bad])
                        }
                        Tier::Junk => g.junk(Ty::Arr, true)?,
                    };
                    a.insert("addresses".into(), addresses);
                    Value::Object(a)
                }
            })
        })?;
        self.field(&mut obj, "minContextSlot", 15, true, |g| {
            g.min_context_slot()
        })?;
        self.field(&mut obj, "innerInstructions", 30, false, |g| {
            g.bool_value(50)
        })?;
        self.field(&mut obj, "innerInstructionsEncoding", 15, true, |g| {
            g.enum_value(
                &[(60, "jsonParsed"), (40, "json")],
                &["base64", "base58", "JSON"],
                true,
            )
        })?;
        let mut params = vec![Value::String(tx)];
        self.push_config(&mut params, obj, 90, snap)?;
        Ok(params)
    }

    fn no_params(&mut self) -> Result<Vec<Value>> {
        Ok(vec![])
    }

    fn params_for(&mut self, method: &str) -> Result<Vec<Value>> {
        match method {
            "getProgramAccounts" => self.gpa(),
            "getTokenAccountsByOwner" => self.token_owner_like(false),
            "getTokenAccountsByDelegate" => self.token_owner_like(true),
            "getTokenAccountsByMint" => self.gtabm(),
            "getAccountInfo" => self.account_info(),
            "getMultipleAccounts" => self.multiple_accounts(),
            "getBalance" => self.balance(),
            "getTokenAccountBalance" => self.key_and_commitment(|g| g.wallet()),
            "getTokenSupply" | "getTokenLargestAccounts" => self.key_and_commitment(|g| g.mint()),
            "getLargestAccounts" => self.largest_accounts(),
            "getSlot" => self.slot(),
            "getVoteAccounts" => self.vote_accounts(),
            "getSupply" => self.supply(),
            "simulateTransaction" => self.simulate(),
            "getHealth" | "getVersion" | "getGenesisHash" => self.no_params(),
            _ => {
                let k = self.any_account_key()?;
                Ok(vec![Value::String(k)])
            }
        }
    }
}

const U64_EDGES: &[u64] = &[
    0,
    1,
    127,
    128,
    129,
    165,
    (1 << 31) - 2,
    (1 << 31) - 1,
    1 << 32,
    1 << 53,
    i64::MAX as u64,
    u64::MAX - 1,
    u64::MAX,
];

const OFFSET_EDGES: &[u64] = &[
    10_485_760,
    10_485_761,
    (1 << 31) - 2,
    (1 << 31) - 1,
    1 << 32,
    1 << 53,
    u64::MAX - 15,
    u64::MAX - 1,
    u64::MAX,
];

const DATA_SIZES: &[u64] = &[
    165, 82, 200, 3762, 752, 653, 1544, 156, 283, 800, 904, 1112, 8624,
];

const BENCH_OFFSETS: &[usize] = &[
    0, 1, 2, 4, 7, 8, 22, 31, 32, 39, 40, 43, 48, 72, 73, 75, 121, 136, 167, 199, 201, 432, 487,
    828,
];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A legacy System transfer with a zero signature and zero blockhash.
fn transfer_tx(payer: [u8; 32], to: [u8; 32], lamports: u64) -> Vec<u8> {
    let mut w = vec![1u8];
    w.extend_from_slice(&[0u8; 64]);
    w.extend_from_slice(&[1, 0, 1, 3]);
    w.extend_from_slice(&payer);
    w.extend_from_slice(&to);
    w.extend_from_slice(&[0u8; 32]);
    w.extend_from_slice(&[0u8; 32]);
    w.extend_from_slice(&[1, 2, 2, 0, 1, 12]);
    w.extend_from_slice(&2u32.to_le_bytes());
    w.extend_from_slice(&lamports.to_le_bytes());
    w
}

// ---------------------------------------------------------------------------------------------
// Params shape and the expected decode answer.

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Shape {
    AsModel,
    Missing,
    Null,
    Object,
    Scalar,
    Empty,
    DropLast,
    ExtraTrailing,
    Nested,
}

/// How many positional params a method requires, or `None` when it ignores `params`.
pub fn required_params(method: &str) -> Option<usize> {
    Some(match method {
        "getHealth" | "getVersion" | "getGenesisHash" => return None,
        "getSlot" | "getVoteAccounts" | "getSupply" | "getLargestAccounts" => 0,
        "getTokenAccountsByOwner" | "getTokenAccountsByDelegate" => 2,
        _ => 1,
    })
}

fn expect_for(method: &str, params: &Value, shape: Shape, strict_junk: bool, tier: Tier) -> Expect {
    if !METHODS.contains(&method) {
        return Expect::MethodNotFound;
    }
    let Some(required) = required_params(method) else {
        return Expect::Ok;
    };
    if shape == Shape::Nested {
        return Expect::Any;
    }
    match params {
        Value::Null if required > 0 => Expect::MissingParams(required),
        Value::Null => Expect::Ok,
        Value::Array(a) if a.len() < required => Expect::MissingParams(required),
        Value::Array(_) if strict_junk => Expect::InvalidParams,
        Value::Array(_) if tier == Tier::Real => Expect::Ok,
        Value::Array(_) => Expect::Any,
        _ => Expect::NotArray,
    }
}

/// A call to one of `methods` and what its decoding must answer.
pub fn call_with_expect(u: &mut Unstructured, methods: &[&str]) -> Result<(RpcCall, Expect)> {
    let table: Vec<(u16, &str)> = methods
        .iter()
        .map(|m| {
            let w = METHOD_WEIGHTS
                .iter()
                .find(|(n, _)| n == m)
                .map_or(2, |(_, w)| *w);
            (w, *m)
        })
        .collect();
    let call_tier = {
        let mut g = Gen {
            u,
            call_tier: Tier::Real,
            used: Tier::Real,
            strict_junk: false,
        };
        g.weighted(&[(85, Tier::Real), (10, Tier::Edge), (5, Tier::Junk)])?
    };
    let mut g = Gen {
        u,
        call_tier,
        used: Tier::Real,
        strict_junk: false,
    };
    let method = g.weighted(&table)?;
    let shape = match call_tier {
        Tier::Real => Shape::AsModel,
        Tier::Edge => g.weighted(&[
            (80, Shape::AsModel),
            (4, Shape::Missing),
            (4, Shape::Null),
            (4, Shape::Empty),
            (4, Shape::DropLast),
            (4, Shape::ExtraTrailing),
        ])?,
        Tier::Junk => g.weighted(&[
            (80, Shape::AsModel),
            (8, Shape::Object),
            (6, Shape::Scalar),
            (6, Shape::Nested),
        ])?,
    };
    if !matches!(shape, Shape::AsModel | Shape::ExtraTrailing) {
        // The shape is the only unusual value, so its expectation stays exact.
        g.call_tier = Tier::Real;
    }
    let mut list = g.params_for(method)?;
    let params = match shape {
        Shape::AsModel => Value::Array(list),
        Shape::Missing | Shape::Null => Value::Null,
        Shape::Empty => Value::Array(vec![]),
        Shape::DropLast => {
            list.pop();
            Value::Array(list)
        }
        Shape::ExtraTrailing => {
            while list.len() < 3 {
                list.push(Value::Null);
            }
            list.push(json!({"extra": true}));
            Value::Array(list)
        }
        Shape::Object => {
            let mut m = Map::new();
            for (i, v) in list.into_iter().enumerate() {
                m.insert(format!("{i}"), v);
            }
            Value::Object(m)
        }
        Shape::Scalar => g.pick_v(&[json!("x"), json!(1), json!(true)])?,
        Shape::Nested => Value::Array(vec![Value::Array(list)]),
    };
    let shape_tier = match shape {
        Shape::AsModel => Tier::Real,
        Shape::Missing | Shape::Null | Shape::Empty | Shape::DropLast | Shape::ExtraTrailing => {
            Tier::Edge
        }
        Shape::Object | Shape::Scalar | Shape::Nested => Tier::Junk,
    };
    let tier = g.used.max(shape_tier);
    let expect = expect_for(method, &params, shape, g.strict_junk, tier);
    Ok((
        RpcCall {
            method: method.to_string(),
            params,
            tier,
        },
        expect,
    ))
}

/// A call to one of `methods`, weighted toward real traffic.
pub fn call_for(u: &mut Unstructured, methods: &[&str]) -> Result<RpcCall> {
    Ok(call_with_expect(u, methods)?.0)
}

/// A call to any method, with a small share of unknown names.
pub fn call(u: &mut Unstructured) -> Result<RpcCall> {
    Ok(call_any_with_expect(u)?.0)
}

/// As [`call`], with the expected decode answer.
pub fn call_any_with_expect(u: &mut Unstructured) -> Result<(RpcCall, Expect)> {
    if crate::chance(u, 1)? {
        let name = crate::pick(u, UNKNOWN_METHODS)?;
        return call_with_expect(u, &[name]);
    }
    call_with_expect(u, METHODS)
}

/// A bounded call to one of `methods`: retries up to 64 times, then fails.
pub fn call_bounded(u: &mut Unstructured, methods: &[&str]) -> Result<RpcCall> {
    for _ in 0..64 {
        let c = call_for(u, methods)?;
        if is_bounded(&c) {
            return Ok(c);
        }
    }
    Err(arbitrary::Error::IncorrectFormat)
}

// ---------------------------------------------------------------------------------------------
// Boundedness.

fn decode_memcmp_len(m: &Map<String, Value>) -> Option<Vec<u8>> {
    let enc = m
        .get("encoding")
        .and_then(Value::as_str)
        .unwrap_or("base58");
    match m.get("bytes")? {
        Value::String(s) => match enc {
            "base58" | "bytes" => bs58::decode(s).into_vec().ok(),
            "base64" => base64::engine::general_purpose::STANDARD.decode(s).ok(),
            _ => None,
        },
        Value::Array(a) => a
            .iter()
            .map(|v| v.as_u64().and_then(|n| u8::try_from(n).ok()))
            .collect(),
        _ => None,
    }
}

/// The offsets of 32-byte, non-zero memcmp filters in a gPA config.
fn selective_offsets(config: &Value) -> Vec<u64> {
    let Some(filters) = config.get("filters").and_then(Value::as_array) else {
        return vec![];
    };
    filters
        .iter()
        .filter_map(|f| f.get("memcmp")?.as_object())
        .filter_map(|m| {
            let offset = m.get("offset")?.as_u64()?;
            let bytes = decode_memcmp_len(m)?;
            (bytes.len() == 32 && bytes.iter().any(|b| *b != 0) && offset < 10_485_760)
                .then_some(offset)
        })
        .collect()
}

fn is_plain_key(v: Option<&Value>, deny: &[&str]) -> bool {
    match v.and_then(Value::as_str) {
        Some(s) => {
            !deny.contains(&s)
                && s != SYSTEM_PROGRAM
                && bs58::decode(s).into_vec().is_ok_and(|b| b.len() == 32)
        }
        None => false,
    }
}

/// Whether `call` is light enough to send to a live mainnet node. Unsure cases are `false`.
pub fn is_bounded(call: &RpcCall) -> bool {
    let p = call.params.as_array();
    let arg = |i: usize| p.and_then(|a| a.get(i));
    match call.method.as_str() {
        "getProgramAccounts" => {
            let Some(program) = arg(0).and_then(Value::as_str) else {
                return true;
            };
            let Some(config) = arg(1) else {
                return false;
            };
            if config
                .get("dataSlice")
                .is_some_and(|d| !d.is_null() && !d.is_object())
            {
                return false;
            }
            let offsets = selective_offsets(config);
            match program {
                SYSTEM_PROGRAM => false,
                TOKEN_PROGRAM | TOKEN_2022_PROGRAM => offsets.iter().any(|o| *o == 32 || *o == 76),
                _ => !offsets.is_empty(),
            }
        }
        "getTokenAccountsByOwner" | "getTokenAccountsByDelegate" => {
            let owner_ok = is_plain_key(arg(0), &[]) && {
                let s = arg(0).and_then(Value::as_str).unwrap_or_default();
                !HUGE_PROGRAMS.contains(&s)
                    && !OTHER_PROGRAMS.contains(&s)
                    && !BIG_MINTS.contains(&s)
                    && !SYSVARS.contains(&s)
            };
            owner_ok || p.is_none_or(|a| a.len() < 2)
        }
        "getTokenAccountsByMint" => {
            let s = arg(0).and_then(Value::as_str).unwrap_or_default();
            is_plain_key(arg(0), BIG_MINTS) && !OTHER_MINTS.contains(&s) && !WALLETS.contains(&s)
                || arg(0).is_none()
        }
        "getMultipleAccounts" => arg(0)
            .and_then(Value::as_array)
            .is_none_or(|keys| keys.len() <= 100),
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet, HashMap};

    fn rng_bytes(seed: u64, n: usize) -> Vec<u8> {
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    fn keys(v: &Value, out: &mut BTreeSet<String>) {
        match v {
            Value::Object(m) => {
                for (k, v) in m {
                    out.insert(k.clone());
                    keys(v, out);
                }
            }
            Value::Array(a) => a.iter().for_each(|v| keys(v, out)),
            Value::String(s) if s == "tokenAccountState" => {
                out.insert(s.clone());
            }
            _ => {}
        }
    }

    const ACCOUNT: &[&str] = &["encoding", "dataSlice", "commitment", "minContextSlot"];

    fn expected_keys(method: &str) -> Vec<&'static str> {
        let mut v: Vec<&str> = match method {
            "getProgramAccounts" => vec![
                "filters",
                "withContext",
                "sortResults",
                "memcmp",
                "dataSize",
                "valueCmp",
                "tokenAccountState",
                "offset",
                "bytes",
            ],
            "getTokenAccountsByOwner" | "getTokenAccountsByDelegate" => vec!["mint", "programId"],
            "getTokenAccountsByMint" => vec!["programId"],
            "getAccountInfo" | "getMultipleAccounts" => vec![],
            "getBalance" | "getSlot" => return vec!["commitment", "minContextSlot"],
            "getTokenAccountBalance" | "getTokenSupply" | "getTokenLargestAccounts" => {
                return vec!["commitment"];
            }
            "getLargestAccounts" => return vec!["commitment", "filter", "sortResults"],
            "getVoteAccounts" => {
                return vec![
                    "commitment",
                    "votePubkey",
                    "keepUnstakedDelinquents",
                    "delinquentSlotDistance",
                ];
            }
            "getSupply" => return vec!["commitment", "excludeNonCirculatingAccountsList"],
            "simulateTransaction" => {
                return vec![
                    "sigVerify",
                    "replaceRecentBlockhash",
                    "commitment",
                    "encoding",
                    "accounts",
                    "addresses",
                    "minContextSlot",
                    "innerInstructions",
                    "innerInstructionsEncoding",
                ];
            }
            _ => return vec![],
        };
        v.extend_from_slice(ACCOUNT);
        v
    }

    #[test]
    fn covers_every_method_and_field_in_every_tier() {
        let mut seen: HashMap<(String, Tier), BTreeSet<String>> = HashMap::new();
        for seed in 0..400_000u64 {
            let bytes = rng_bytes(seed, 512);
            let mut u = Unstructured::new(&bytes);
            let Ok(c) = call(&mut u) else { continue };
            let entry = seen.entry((c.method.clone(), c.tier)).or_default();
            keys(&c.params, entry);
        }
        let mut missing = Vec::new();
        for m in METHODS {
            for t in [Tier::Real, Tier::Edge, Tier::Junk] {
                let Some(found) = seen.get(&(m.to_string(), t)) else {
                    missing.push(format!("{m} {t:?}: no call"));
                    continue;
                };
                for k in expected_keys(m) {
                    if !found.contains(k) {
                        missing.push(format!("{m} {t:?}: {k}"));
                    }
                }
            }
        }
        assert!(missing.is_empty(), "missing: {missing:#?}");
    }

    #[test]
    fn real_calls_have_real_expectations() {
        for seed in 0..20_000u64 {
            let bytes = rng_bytes(seed, 512);
            let mut u = Unstructured::new(&bytes);
            let Ok((c, e)) = call_with_expect(&mut u, METHODS) else {
                continue;
            };
            if c.tier == Tier::Real {
                assert_eq!(e, Expect::Ok, "{}", c.body(1));
            }
        }
    }

    #[test]
    fn bounded_calls_skip_huge_scans() {
        let gpa = |p: Value| RpcCall {
            method: "getProgramAccounts".into(),
            params: p,
            tier: Tier::Real,
        };
        assert!(!is_bounded(&gpa(
            json!([TOKEN_PROGRAM, {"encoding": "base64"}])
        )));
        assert!(!is_bounded(&gpa(
            json!([TOKEN_PROGRAM, {"filters": [{"dataSize": 165}, {"memcmp": {"offset": 0, "bytes": BIG_MINTS[0]}}]}])
        )));
        assert!(is_bounded(&gpa(
            json!([TOKEN_PROGRAM, {"filters": [{"dataSize": 165}, {"memcmp": {"offset": 32, "bytes": WALLETS[0]}}]}])
        )));
        assert!(!is_bounded(&gpa(
            json!([OTHER_PROGRAMS[0], {"filters": [{"memcmp": {"offset": 32, "bytes": SYSTEM_PROGRAM}}]}])
        )));
        let mint = |m: &str| RpcCall {
            method: "getTokenAccountsByMint".into(),
            params: json!([m]),
            tier: Tier::Real,
        };
        assert!(!is_bounded(&mint(BIG_MINTS[0])));
        let gma = RpcCall {
            method: "getMultipleAccounts".into(),
            params: json!([vec![WALLETS[0]; 101]]),
            tier: Tier::Real,
        };
        assert!(!is_bounded(&gma));
        let bytes = rng_bytes(7, 4096);
        let mut u = Unstructured::new(&bytes);
        for _ in 0..50 {
            if let Ok(c) = call_bounded(&mut u, METHODS) {
                assert!(is_bounded(&c));
            }
        }
    }

    /// Writes 2 bodies per method and tier into `$CLOUDBREAK_FUZZ_WRITE_SEEDS`.
    #[test]
    #[ignore]
    fn write_seed_examples() {
        let dir =
            std::env::var("CLOUDBREAK_FUZZ_WRITE_SEEDS").expect("set CLOUDBREAK_FUZZ_WRITE_SEEDS");
        let mut count: HashMap<(String, Tier), usize> = HashMap::new();
        for seed in 0..50_000u64 {
            let bytes = rng_bytes(seed, 512);
            let Ok(c) = call(&mut Unstructured::new(&bytes)) else {
                continue;
            };
            let n = count.entry((c.method.clone(), c.tier)).or_default();
            if *n < 2 {
                let method: String = c
                    .method
                    .chars()
                    .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                    .collect();
                let name = format!("{dir}/model-{method}-{:?}-{n}.json", c.tier);
                std::fs::write(name, serde_json::to_vec(&c.body(1)).unwrap()).unwrap();
                *n += 1;
            }
        }
    }
}
