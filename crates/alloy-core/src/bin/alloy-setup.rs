//! Creates the keys, certificates and configuration of a new cluster.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use alloy_core::access::{ACCESS_FILE, Access, CA_FILE};
use alloy_core::protocol::{
    HEARTBEAT_SUBJECT, JOBS_BUCKET, OUTPUTS_BUCKET, RESULT_SUBJECT, WORK_SUBJECT, guest_inbox,
    guest_subject,
};
use anyhow::{Context, Result, bail, ensure};
use nkeys::KeyPair as NatsKey;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};

const NODE_CONFIG: &str = include_str!("../../../../node-config.example.toml");

/// Private key of the certificate authority. With it, the address of the server
/// can change without new keys for every machine.
const CA_KEY_FILE: &str = "ca-key.pem";

/// Where browsers reach NATS, which they can only do through a WebSocket.
const WEB_SOCKET_PORT: u16 = 4223;

fn main() -> Result<()> {
    let hosts: Vec<String> = std::env::args().skip(1).collect();
    let Some(host) = hosts.first().filter(|host| !host.starts_with('-')) else {
        eprintln!(
            "Usage: alloy-setup HOST [OTHER_HOST...]\n       \
                    alloy-setup guest NAME [FOLDER]\n       \
                    alloy-setup revoke NAME [FOLDER]\n\n\
             Creates the folder `cluster`. HOST is the name or IP address that the machines\n\
             use to reach this one, or `localhost` to try alloy on a single machine.\n\
             If the folder exists, only the address changes, and the keys stay.\n\n\
             `guest` creates a key for someone else, who can only run jobs that the master\n\
             checks. `revoke` takes that key away. FOLDER has the nats.conf of the server,\n\
             and is `cluster/server` if left out."
        );
        std::process::exit(2);
    };
    if let [command, name, folder @ ..] = &hosts[..]
        && (command == "guest" || command == "revoke")
    {
        let folder = folder.first().map_or("cluster/server", String::as_str);
        return change_guests(
            command == "guest",
            name,
            &Path::new(folder).join("nats.conf"),
        );
    }
    let root = Path::new("cluster");
    if root.exists() {
        return change_address(root, host, &hosts);
    }
    fs::create_dir(root).context("could not create the folder `cluster`")?;
    let server = root.join("server");
    fs::create_dir(&server)?;

    let ca_key = KeyPair::generate()?;
    let ca = ca_params()?.self_signed(&ca_key)?.pem();
    write_private(&server.join(CA_KEY_FILE), &ca_key.serialize_pem())?;
    write_server_certificate(&server, &hosts, ca_key)?;

    let master = NatsKey::new_user();
    let worker = NatsKey::new_user();
    fs::write(server.join("nats.conf"), nats_config(&master, &worker))?;
    for (name, key) in [("master", master), ("worker", worker)] {
        let folder = root.join(name);
        fs::create_dir(&folder)?;
        fs::write(folder.join(CA_FILE), &ca)?;
        let access = Access {
            url: format!("tls://{host}:4222"),
            key: key.seed()?,
        };
        write_private(&folder.join(ACCESS_FILE), &toml::to_string(&access)?)?;
    }
    fs::write(root.join("worker/node-config.toml"), NODE_CONFIG)?;

    println!(
        "Created the folder `cluster`:\n\
         - server: used by NATS on this machine\n\
         - master: for scripts that send jobs. Whoever has it can run code on every worker\n\
         - worker: copy it to each machine that runs jobs, and edit node-config.toml there"
    );
    Ok(())
}

/// Gives the server a certificate for other hosts. The keys of the machines stay.
fn change_address(root: &Path, host: &str, hosts: &[String]) -> Result<()> {
    let server = root.join("server");
    let ca_key = fs::read_to_string(server.join(CA_KEY_FILE)).context(
        "the folder `cluster` exists, but an older alloy-setup created it without what \
         is needed to change the address. Delete the folder to start over, with new keys",
    )?;
    write_server_certificate(&server, hosts, KeyPair::from_pem(&ca_key)?)?;
    for name in ["master", "worker"] {
        let path = root.join(name).join(ACCESS_FILE);
        let mut access: Access = toml::from_str(&fs::read_to_string(&path)?)?;
        let port = access.url.rsplit(':').next().unwrap_or("4222");
        access.url = format!("tls://{host}:{port}");
        write_private(&path, &toml::to_string(&access)?)?;
    }
    println!(
        "The address is now {host}. The keys did not change.\n\
         - Start the server again, with the new files in cluster/server\n\
         - In each copy of the folders master and worker, on every machine, change\n  \
           the address in the `url` of cluster.toml"
    );
    Ok(())
}

/// Gives a key to a guest, or takes it away.
fn change_guests(add: bool, name: &str, path: &Path) -> Result<()> {
    let config =
        fs::read_to_string(path).with_context(|| format!("could not read {}", path.display()))?;
    let again = "The server reads its file again when it starts, or when it gets the signal HUP.";
    if !add {
        fs::write(path, remove_guest(&config, name)?)?;
        println!(
            "The key of the guest {name} is gone from {}.\n{again}",
            path.display()
        );
        return Ok(());
    }
    let key = NatsKey::new_user();
    fs::write(path, add_guest(&config, name, &key.public_key())?)?;
    println!(
        "Created the guest {name} in {}.\n{again}\n\n\
         This is the key of the guest. It is not saved anywhere:\n\n  {name}.{}\n\n\
         The guest pastes it as the worker key in the page of the worker. It only gets\n\
         WebAssembly jobs, and sees the code and the input of those jobs.",
        path.display(),
        key.seed()?
    );
    Ok(())
}

/// Where the block of a guest starts and ends in the configuration.
fn guest_marks(name: &str) -> (String, String) {
    (
        format!("    # Guest {name}\n"),
        format!("    # End of guest {name}\n"),
    )
}

/// A guest can only use subjects with its name, so the master knows who it is,
/// and the guest cannot read what the master says to the others.
fn add_guest(config: &str, name: &str, public_key: &str) -> Result<String> {
    let valid = |char: char| char.is_ascii_lowercase() || char.is_ascii_digit() || char == '-';
    ensure!(
        !name.is_empty() && name.len() <= 32 && name.chars().all(valid),
        "the name of a guest has up to 32 lowercase letters, digits and hyphens"
    );
    let (start, end) = guest_marks(name);
    ensure!(!config.contains(&start), "there is a guest {name} already");
    // The list of users ends here.
    let list_end = "  ]\n}";
    let at = config
        .rfind(list_end)
        .context("this nats.conf has no list of users like the one that alloy-setup creates")?;
    let block = format!(
        "{start}    {{\n      nkey: {public_key}\n      permissions: {{\n        \
         publish: [\"{}\"]\n        subscribe: [\"{}.>\"]\n      }}\n    }}\n{end}",
        guest_subject(name, ">"),
        guest_inbox(name),
    );
    Ok(format!("{}{block}{}", &config[..at], &config[at..]))
}

fn remove_guest(config: &str, name: &str) -> Result<String> {
    let (start, end) = guest_marks(name);
    let (Some(from), Some(to)) = (config.find(&start), config.find(&end)) else {
        bail!("there is no guest {name}");
    };
    Ok(format!("{}{}", &config[..from], &config[to + end.len()..]))
}

fn ca_params() -> Result<CertificateParams> {
    let mut params = CertificateParams::new(Vec::new())?;
    params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    params
        .distinguished_name
        .push(DnType::CommonName, "alloy cluster");
    params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    Ok(params)
}

/// Whoever has the key of the authority can pass for the server, like whoever has
/// the key of the server. Both stay in the folder of the server.
fn write_server_certificate(server: &Path, hosts: &[String], ca_key: KeyPair) -> Result<()> {
    let issuer = Issuer::new(ca_params()?, ca_key);
    let (certificate, key) = create_server_certificate(hosts, &issuer)?;
    fs::write(server.join("server.pem"), certificate)?;
    write_private(&server.join("server-key.pem"), &key)
}

fn create_server_certificate(
    hosts: &[String],
    issuer: &Issuer<'_, KeyPair>,
) -> Result<(String, String)> {
    let mut names = hosts.to_vec();
    names.extend(["localhost".into(), "127.0.0.1".into()]);
    names.sort();
    names.dedup();
    let mut params = CertificateParams::new(names)?;
    params
        .distinguished_name
        .push(DnType::CommonName, "alloy server");
    params.use_authority_key_identifier_extension = true;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let key = KeyPair::generate()?;
    let certificate = params.signed_by(&key, issuer)?.pem();
    Ok((certificate, key.serialize_pem()))
}

/// Workers can read jobs and write outputs, but not create or change jobs.
fn nats_config(master: &NatsKey, worker: &NatsKey) -> String {
    let mut publish = vec![
        WORK_SUBJECT.to_string(),
        RESULT_SUBJECT.to_string(),
        HEARTBEAT_SUBJECT.to_string(),
        format!("$O.{OUTPUTS_BUCKET}.>"),
    ];
    for bucket in [JOBS_BUCKET, OUTPUTS_BUCKET] {
        publish.extend([
            format!("$JS.API.STREAM.INFO.OBJ_{bucket}"),
            format!("$JS.API.STREAM.MSG.GET.OBJ_{bucket}"),
            format!("$JS.API.DIRECT.GET.OBJ_{bucket}.>"),
            format!("$JS.API.CONSUMER.CREATE.OBJ_{bucket}"),
            format!("$JS.API.CONSUMER.CREATE.OBJ_{bucket}.>"),
            format!("$JS.API.CONSUMER.DELETE.OBJ_{bucket}.>"),
            format!("$JS.FC.OBJ_{bucket}.>"),
        ]);
    }
    let publish = publish
        .iter()
        .map(|subject| format!("          \"{subject}\""))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        r#"# Created by alloy-setup.
jetstream {{ store_dir: "/data" }}

tls {{
  cert_file: "/etc/alloy/server.pem"
  key_file: "/etc/alloy/server-key.pem"
}}

# Workers in a browser connect here.
websocket {{
  port: {WEB_SOCKET_PORT}
  tls {{
    cert_file: "/etc/alloy/server.pem"
    key_file: "/etc/alloy/server-key.pem"
  }}
}}

authorization {{
  users: [
    # Master
    {{ nkey: {} }}
    # Workers
    {{
      nkey: {}
      permissions: {{
        publish: [
{publish}
        ]
        subscribe: ["_INBOX.>"]
      }}
    }}
  ]
}}
"#,
        master.public_key(),
        worker.public_key(),
    )
}

/// Creates a file that only its owner can read, in place of an older one.
fn write_private(path: &Path, text: &str) -> Result<()> {
    // An existing file would keep its permissions.
    let _ = fs::remove_file(path);
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)?.write_all(text.as_bytes())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guest_comes_and_goes_without_touching_the_others() {
        let config = nats_config(&NatsKey::new_user(), &NatsKey::new_user());
        let with_ana = add_guest(&config, "ana", "UANA").unwrap();
        let with_both = add_guest(&with_ana, "bob-2", "UBOB").unwrap();
        // Each guest can only use its own subjects.
        assert!(with_both.contains("publish: [\"alloy.guest.bob-2.>\"]"));
        assert!(with_both.contains("subscribe: [\"_INBOX_bob-2.>\"]"));
        assert!(with_both.ends_with("  ]\n}\n"));

        assert!(add_guest(&with_both, "ana", "UOTHER").is_err());
        assert!(add_guest(&config, "Ana Maria", "UANA").is_err());
        assert!(add_guest(&config, "*", "UANA").is_err());
        assert!(remove_guest(&config, "ana").is_err());

        let without_ana = remove_guest(&with_both, "ana").unwrap();
        assert!(!without_ana.contains("UANA") && without_ana.contains("UBOB"));
        assert_eq!(remove_guest(&without_ana, "bob-2").unwrap(), config);
    }
}
