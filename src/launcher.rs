//! How the operator reached this binary, for the commands we print back at them.
//!
//! The npm wrapper (`npx -y nuthatch-indexer`) runs a cached binary that is not on `PATH`, so a hint
//! saying `nuthatch dev` fails with "command not found" when pasted. The wrapper sets
//! [`ENV_VAR`] to [`NPX`] when it spawns the binary; hints then name the command that works.

/// Set by `npm/bin/nuthatch.js` on the binary it spawns.
pub const ENV_VAR: &str = "NUTHATCH_INVOKED_VIA";
/// The value [`ENV_VAR`] carries when the npm wrapper launched us.
pub const NPX: &str = "npx";

/// What to type to run this binary, given the value of [`ENV_VAR`].
pub fn program_for(via: Option<&str>) -> &'static str {
    match via {
        Some(NPX) => "npx -y nuthatch-indexer",
        _ => "nuthatch",
    }
}

/// What to type to run this binary, from the environment.
pub fn program() -> &'static str {
    program_for(std::env::var(ENV_VAR).ok().as_deref())
}

/// `nuthatch <rest>` as the operator should type it, e.g. `command("dev --detach")`.
pub fn command(rest: &str) -> String {
    format!("{} {rest}", program())
}

/// Every `` `nuthatch <cmd>` `` quoted in `text`, respelt for `program`.
pub fn respell(text: &str, program: &str) -> String {
    text.replace("`nuthatch ", &format!("`{program} "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_runs_keep_the_bare_name() {
        assert_eq!(program_for(None), "nuthatch");
        assert_eq!(program_for(Some("")), "nuthatch");
        assert_eq!(program_for(Some("other")), "nuthatch");
    }

    #[test]
    fn the_npm_wrapper_gets_the_npx_form() {
        assert_eq!(program_for(Some("npx")), "npx -y nuthatch-indexer");
    }

    #[test]
    fn only_quoted_commands_are_respelt() {
        let text = "no nuthatch.toml; run `nuthatch init`, a `nuthatch.toml` key";
        assert_eq!(respell(text, "nuthatch"), text);
        assert_eq!(
            respell(text, "npx -y nuthatch-indexer"),
            "no nuthatch.toml; run `npx -y nuthatch-indexer init`, a `nuthatch.toml` key"
        );
    }
}
