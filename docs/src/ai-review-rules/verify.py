"""Check the production decision function with Verus (no Cargo dependency)."""
import os
import pathlib
import subprocess
import tempfile

source = pathlib.Path(__file__).resolve().parents[3] / "src" / "review.rs"
policy = source.read_text().split("#[derive(Default)]", 1)[0]
policy = policy[policy.index("#[derive"):]
signature = "-> Verdict {"
assert policy.count(signature) == 1
verified = policy.replace(signature, """-> (answer: Verdict)
    ensures
        (answer == Verdict::Allow) <==>
            (scope == Scope::Eligible && verdict == Verdict::Allow && current),
        (answer == Verdict::Deny) <==>
            (scope == Scope::Blocked || verdict == Verdict::Deny),
        (answer == Verdict::Ask) <==>
            (scope != Scope::Blocked && verdict != Verdict::Deny &&
             (scope != Scope::Eligible || verdict != Verdict::Allow || !current)),
{""")
with tempfile.TemporaryDirectory() as tmp:
    file = pathlib.Path(tmp) / "policy.rs"
    file.write_text("use vstd::prelude::*;\nverus! {\n" + verified + "\n}\n")
    subprocess.run([os.environ.get("VERUS", "verus"), "--edition", "2024",
                    "--crate-type", "lib", "--no-cheating", str(file)], check=True)
