use std::env;
use std::process;

use sqlite_sync_rs::{
    bytes_to_hex, ed25519_public_key, ed25519_sign, ed25519_verify, generate_uuid_v7,
    hex_to_bytes, sha256_operations, HLClock, Hlc, VectorClock,
};

fn usage() {
    eprintln!(
        "sqlite-sync-rs - Rust core primitive CLI for sqlite-sync-core\n\n\
         Usage:\n\
           sqlite-sync-rs uuid7\n\
           sqlite-sync-rs hlc <node-id>\n\
           sqlite-sync-rs vc-increment <vc-json> <device-id-hex>\n\
           sqlite-sync-rs vc-merge <vc1-json> <vc2-json>\n\
           sqlite-sync-rs vc-compare <vc1-json> <vc2-json>\n\
           sqlite-sync-rs hash-ops <op-id-hex>...\n\
           sqlite-sync-rs ed25519-pubkey <seed-hex-32>\n\
           sqlite-sync-rs ed25519-sign <seed-hex-32> <msg-hex>\n\
           sqlite-sync-rs ed25519-verify <pub-hex-32> <msg-hex> <sig-hex-64>\n\
           sqlite-sync-rs self-test"
    );
}

fn run() -> Result<(), String> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 2 {
        usage();
        return Err("Missing subcommand".to_string());
    }

    match args[1].as_str() {
        "uuid7" => {
            println!("{}", bytes_to_hex(&generate_uuid_v7()));
        }
        "hlc" => {
            let node_id = args.get(2).map(String::as_str).unwrap_or("local");
            let clock = HLClock::new(node_id);
            println!("{}", clock.now().pack());
        }
        "vc-increment" => {
            if args.len() != 4 {
                return Err("Usage: vc-increment <vc-json> <device-id-hex>".to_string());
            }
            let mut vc = VectorClock::from_json(&args[2])?;
            vc.increment(&args[3])?;
            println!("{}", vc.to_json());
        }
        "vc-merge" => {
            if args.len() != 4 {
                return Err("Usage: vc-merge <vc1-json> <vc2-json>".to_string());
            }
            let vc1 = VectorClock::from_json(&args[2])?;
            let vc2 = VectorClock::from_json(&args[3])?;
            println!("{}", vc1.merge(&vc2).to_json());
        }
        "vc-compare" => {
            if args.len() != 4 {
                return Err("Usage: vc-compare <vc1-json> <vc2-json>".to_string());
            }
            let vc1 = VectorClock::from_json(&args[2])?;
            let vc2 = VectorClock::from_json(&args[3])?;
            if vc1 == vc2 {
                println!("equal");
            } else if vc1.dominates(&vc2) {
                println!("dominates");
            } else if vc2.dominates(&vc1) {
                println!("dominated");
            } else {
                println!("concurrent");
            }
        }
        "hash-ops" => {
            let mut ids = Vec::with_capacity(args.len().saturating_sub(2));
            for raw in &args[2..] {
                let bytes = hex_to_bytes(raw)?;
                if bytes.len() != 16 {
                    return Err(format!(
                        "Operation ID must be 16 bytes (32 hex chars), got {} bytes",
                        bytes.len()
                    ));
                }
                let mut arr = [0u8; 16];
                arr.copy_from_slice(&bytes);
                ids.push(arr);
            }
            println!("{}", bytes_to_hex(&sha256_operations(&ids)));
        }
        "ed25519-pubkey" => {
            if args.len() != 3 {
                return Err("Usage: ed25519-pubkey <seed-hex-32>".to_string());
            }
            let raw = hex_to_bytes(&args[2])?;
            let seed: [u8; 32] = raw
                .try_into()
                .map_err(|_| "Seed must be 32 bytes (64 hex chars)".to_string())?;
            println!("{}", bytes_to_hex(&ed25519_public_key(&seed)));
        }
        "ed25519-sign" => {
            if args.len() != 4 {
                return Err("Usage: ed25519-sign <seed-hex-32> <msg-hex>".to_string());
            }
            let seed: [u8; 32] = hex_to_bytes(&args[2])?
                .try_into()
                .map_err(|_| "Seed must be 32 bytes (64 hex chars)".to_string())?;
            let msg = if args[3].is_empty() {
                Vec::new()
            } else {
                hex_to_bytes(&args[3])?
            };
            println!("{}", bytes_to_hex(&ed25519_sign(&seed, &msg)));
        }
        "ed25519-verify" => {
            if args.len() != 5 {
                return Err("Usage: ed25519-verify <pub-hex-32> <msg-hex> <sig-hex-64>".to_string());
            }
            let pk: [u8; 32] = hex_to_bytes(&args[2])?
                .try_into()
                .map_err(|_| "Public key must be 32 bytes (64 hex chars)".to_string())?;
            let msg = if args[3].is_empty() {
                Vec::new()
            } else {
                hex_to_bytes(&args[3])?
            };
            let sig: [u8; 64] = hex_to_bytes(&args[4])?
                .try_into()
                .map_err(|_| "Signature must be 64 bytes (128 hex chars)".to_string())?;
            if ed25519_verify(&pk, &msg, &sig) {
                println!("valid");
            } else {
                return Err("invalid signature".to_string());
            }
        }
        "self-test" => {
            let id = generate_uuid_v7();
            if id[6] >> 4 != 7 || id[8] >> 6 != 0b10 {
                return Err("UUIDv7 invariant failed".to_string());
            }
            let h = Hlc::unpack(&HLClock::new("selftest").now().pack())?;
            let dev_a = "11111111111111111111111111111111";
            let dev_b = "22222222222222222222222222222222";
            let mut vc_a = VectorClock::new();
            vc_a.increment(dev_a)?;
            let mut vc_b = VectorClock::new();
            vc_b.increment(dev_b)?;
            if !vc_a.are_concurrent(&vc_b) {
                return Err("VectorClock concurrency check failed".to_string());
            }
            let digest = sha256_operations(&[id]);
            let seed = [0x5au8; 32];
            let pk = ed25519_public_key(&seed);
            let sig = ed25519_sign(&seed, &digest);
            if !ed25519_verify(&pk, &digest, &sig) {
                return Err("Ed25519 self-test failed".to_string());
            }
            println!(
                "OK uuid7={} hlc={} merged_vc={} hash={} ed25519=ok",
                bytes_to_hex(&id),
                h.pack(),
                vc_a.merge(&vc_b).to_json(),
                bytes_to_hex(&digest)
            );
        }
        "-h" | "--help" | "help" => {
            usage();
        }
        other => {
            usage();
            return Err(format!("Unknown subcommand: {other}"));
        }
    }
    Ok(())
}

fn main() {
    if let Err(err) = run() {
        eprintln!("error: {err}");
        process::exit(1);
    }
}
