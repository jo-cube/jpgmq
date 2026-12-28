"""Sign disposable builds through the publication gate without uploading."""
import os
import secrets
import subprocess
from tempfile import TemporaryDirectory

from fixture import root


def sign_and_verify(version, release, files):
    with TemporaryDirectory(prefix="jpgmq-") as home:
        password = secrets.token_urlsafe(32)
        env = dict(os.environ, GNUPGHOME=home)

        def gpg(*arguments, unlock=False):
            return subprocess.run(
                ["gpg", "--no-options", "--batch", "--no-tty", "--no-auto-key-retrieve",
                 "--pinentry-mode", "loopback", *arguments], env=env, check=True,
                input=(password + "\n").encode() if unlock else None, stdout=subprocess.PIPE, timeout=60,
            ).stdout

        try:
            gpg("--passphrase-fd", "0", "--quick-generate-key", "Disposable release test",
                "rsa3072", "sign", "1d", unlock=True)
            key = gpg("--passphrase-fd", "0", "--armor", "--export-secret-keys", unlock=True)
            signing = dict(env, ORG_GRADLE_PROJECT_mavenCentralUsername="offline",
                           ORG_GRADLE_PROJECT_mavenCentralPassword="offline",
                           ORG_GRADLE_PROJECT_signingInMemoryKey=key.decode(),
                           ORG_GRADLE_PROJECT_signingInMemoryKeyPassword=password)

            def check(candidate, fault="", refusal=None):
                result = subprocess.run(
                    ["./gradlew", "--offline", "--no-daemon", "--warning-mode=fail",
                     "-I", "scripts/rehearsal.gradle", "verifyReleaseArtifacts", "-PpublishRelease=true",
                     f"-PreleaseChecksums={release / 'SHA256SUMS'}", f"-PreleaseVersion={candidate}",
                     f"-Pfault={fault}"], env=signing, cwd=root, timeout=180,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                )
                log = release.parent / f"signing-{fault.replace(' ', '-') or 'release'}.log"
                log.write_text(result.stdout)
                if refusal:
                    if result.returncode == 0 or refusal not in result.stdout:
                        raise RuntimeError(f"Expected refusal for {fault}: {refusal}. See {log.relative_to(root)}.")
                    print(f"Rejected {fault}: {refusal}", flush=True)
                elif result.returncode:
                    raise RuntimeError(f"Offline release verification failed. See {log.relative_to(root)}.")

            check("0.1.0-SNAPSHOT", "snapshot", "Remote publication requires an explicit non-SNAPSHOT releaseVersion.")
            check(version + "-other", "wrong version", "Publication differs from the validated release.")
            check(version, "changed", "Publication differs from the validated release.")
            check(version, "unsigned", "Missing signature for")
            check(version)
            for name, artifact in files.items():
                gpg("--verify", str(artifact) + ".asc", str(release / name))
                print(f"Verified signature for {name}", flush=True)
        finally:
            subprocess.run(["gpgconf", "--homedir", home, "--kill", "all"], env=env, check=True, timeout=20)
