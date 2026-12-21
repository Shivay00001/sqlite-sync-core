use std::env;
use std::process;

use sqlite_sync_rs::{
    bytes_to_hex, generate_uuid_v7, hex_to_bytes, sha256_operations, HLClock, Hlc, VectorClock,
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
            println!(
                "OK uuid7={} hlc={} merged_vc={} hash={}",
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
