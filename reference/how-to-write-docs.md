# How to write docs

House rules for prose in `docs/` and `reference/`. Read this before editing
either tree. The rules started from the Vercel writing guidelines
(vercel-labs/writing-guidelines, `command.md`), but every rule bifrost keeps
is stated here, so this file stands alone: a Vercel rule not written here
does not apply. Where this file and AGENTS.md disagree, AGENTS.md wins.

## Know which page you are writing

Each page does one job. Decide which before writing:

- **How-to**: the reader is mid-task. Terse, imperative, numbered steps.
- **Reference**: the reader looks one thing up. Neutral, exhaustive,
  quotable, organized by surface (trait, method, type, cursor tag).
- **Conceptual**: the reader wants the model. Explain it so they could teach
  it back; examples welcome.
- **Troubleshooting**: the reader hit a refusal. Name the cause, then the fix.

Title a page by the reader's question, not the engineer's name for the
feature, and give it a goal you could test ("configure", "explain",
"debug").

## Size a page so it can be read

A `reference/` page is read whole by every agent that works in its crate, so
its length is paid for on every task. Keep a page under about 1,500 lines.
A crate whose reference outgrows that becomes a short index page,
`reference/<crate>.md`, plus one page per subsystem under
`reference/<crate>/`. The index states what the crate is, lists the pages
with one line each, and holds only the contracts every subsystem shares.

## Open every page and section with a summary

- The page opens with one paragraph saying what it covers and where the
  detailed parts live.
- Every `##` and `###` section opens with a sentence that says what the
  section is about. A section that starts with a list or a code block has no
  antecedent.
- A body paragraph whose first sentence could stand alone as a heading is a
  cold open; carry the prior subject forward instead.

## Voice

- Address the reader as `you`, never "the user" or "one". "The user" is
  fine when it names the end user of ratatoskr, as the product yardstick
  does.
- Active voice. Test: append "by monkeys". If the sentence still parses, it's
  passive; name who does the thing (usually the crate, the server, the
  engine, or you).
- Imperative for steps: "Run `brokkr check`", not "You will need to run".
- Contractions are fine (`can't`, `doesn't`, `you'll`).
- Present tense, unless the behavior is genuinely future.
- Limit `we` to deliberate project actions ("we refuse this because..."),
  never as a stand-in for `you`.
- No rhetorical questions.
- No spec-sheet voice: "provides", "is configurable", "is explicitly
  labeled". Say what happens.
- No personified artifacts doing physical things. "The token holds" becomes
  "the token is stored"; "the cursor carries" becomes "the cursor has".
- No metaphor verbs standing in for the literal step: `lands`, `hits`,
  `moves through`, `bites`, `carries`. Name the action.

## Sentences and paragraphs

- Aim for sentences under 20 words. Long technical rules can run longer, but
  if you have to reread one, split it: name the subject, the action and the
  consequence.
- No pronouns reaching back several sentences. Repeat the noun.
- No stop-start fragments splitting one idea ("It refuses. This is
  deliberate. It prevents X." is one sentence).
- No recap transitions ("With this in place...", "Now that we've seen...").
  Pivot straight to the next point.
- No template framing ("The question most teams face is whether..."): the
  angle comes from this page.
- Paragraphs of two to four sentences, one idea each. A paragraph past five
  sentences is either two paragraphs or a list.
- Three or more parallel items in a sentence become a list.
- Don't say the same thing twice ("never bites, so it never refuses").

## Words

- Banned as descriptions of reader effort: `easy`, `simple`, `quick`,
  `simply`.
- Filler to cut: `very`, `just`, `really`.
- Weasel words need a figure or a narrower claim: `many`, `often`,
  `typically`, `generally`, `significantly`.
- Vague quantifiers (`near-zero`, `sub-second`, `most runs`) need the
  figure and its source.
- Spell out an acronym on first use, and define a term the first time it
  appears, linking to the section that explains it. Protocol acronyms the
  crate is named for (IMAP, JMAP, SMTP) need no expansion.
- Sizes and durations take a space and an uppercase unit (`64 KB`,
  `200 ms`), with seconds written bare (`30s`). Sizes may use binary units
  (`KiB`, `MiB`) for exact byte budgets. For example, write `4 MiB` for a
  budget of `4 x 1024 x 1024` bytes.
- No all-caps emphasis. Bold is for a list item's term or a critical fact,
  never for tone; reaching for bold means the sentence is weak.
- Inline code for paths, file extensions, identifiers, keys and short
  snippets: anything that would look wrong outside a monospace font.

## Say each fact once

A fact stated in two sections drifts: one copy gets the new case and the
other doesn't. State it once, in the section that owns it, and link there
from everywhere else. A cross-crate contract lives in the page of the crate
that defines it (`reference/error-model.md` for `AccountError`), and the
consuming crates' pages link to it rather than restating it.

Two places can still both mention a rule when one is the reader's entry
point (a refusal table row) and the other the full statement; the entry
point names it and links, it doesn't restate the conditions.

## Earn every detail

- A document states the current contract. Dated history ("this changed",
  "used to", "this paragraph said X until...", "landed in commit abc"),
  review-round narration and deferred work belong in git history and
  `notes/`, not in `docs/` or `reference/`.
- The reason for a contract stays: the product-yardstick choice and the
  user expectation that settled it, or the failure mode a rule prevents.
  How the project arrived at it goes.
- Cut a number, name or implementation detail if a more general phrasing
  wouldn't change what the reader understands or does.
- Internal type and function names belong in `reference/` when a reader
  changing the code needs them, and nowhere in `docs/`.
- `docs/` doesn't send readers to AGENTS.md or CLAUDE.md. Write the context
  in.
- A limit or behavior that is unverified against a live server says so, in
  one clause, at the rule it qualifies.

## Citations

- Cite an RFC by number and section ("RFC 8984 section 1.4.6").
- Never cite a `notes/` document or a findings-entry id. Carry the context
  inline.
- Avoid source line numbers; they drift. Name the function or type.

## Headings

- Sentence case: "Cursor envelope versions", not "Cursor Envelope Versions".
- Descriptive, so a reader can guess the content: never `Overview`, `Notes`,
  `Caveats` alone.
- A heading quoted elsewhere is an interface. Code comments and other docs
  cite sections by heading text (`reference/sync/stream.md` "Identity
  generations"). Before renaming or moving one, run `rg -n "<file>.md"`
  across the tree and update every citation in the same commit, or keep the
  text.
- Moving a section to another level or page keeps its text, so citations by
  name still resolve once their path is updated.
- H1 is the page title only; use H2 and H3 below it. A fourth level becomes
  a bolded list lead.
- Plain text in headings where possible, under about 60 characters, no
  trailing punctuation.

## Lists

- Introduce a list with a colon.
- Bulleted for unordered, numbered for sequences.
- `- **Term**: description` for definition-style lists.
- No trailing period on fragment items; full-sentence items take periods.
  Don't mix the two in one list.

## Code blocks and examples

- Every block has a language tag (`rust`, `toml`, `text`, `sh`).
- Introduce every block in prose: what it shows and why it's there.
- Omit defaults and keep comments inside a block minimal.
- Keep blocks at or under 80 columns where the content allows, and under 25
  lines; split longer ones with prose.
- Placeholders are descriptive, not angle-bracketed. Inside a grammar or
  wire-format description, `<n>`-style notation is fine because it is the
  grammar.

## Links and source layout

- Link text names the destination; never a bare URL, `here` or `link`.
- One blank line before a heading and around a code block; no `---` rules
  between sections and no extra blank lines.

## Refusal tables

- Columns: the error kind or message key, the cause, the fix.
- The fix is an action the reader can take, imperative.
- A row whose full conditions live elsewhere links there instead of
  restating them.

## Typography and wrapping

- Files stay ASCII: no curly quotes, no ellipsis character, no
  non-breaking spaces, no em or en dashes. Those are gremlins under
  AGENTS.md. Check with `rg -n "[^\x00-\x7F]" FILE`.
- A hyphen as punctuation is a gremlin of the same kind. Use a colon, comma
  or period.
- Hard-wrap prose at about 78 columns.

## Before you commit a rewrite

1. In a prose rewrite, every technical claim survived: reword, don't
   re-derive. A claim that changes is a factual correction or a retirement,
   not a rewrite: verify it against the code, and say in the commit message
   what changed and why.
2. Every heading cited elsewhere still exists with the same text, and every
   citation of a moved section names its new path.
3. Every internal anchor link resolves (GitHub slugs: lowercase, spaces to
   hyphens, punctuation dropped).
4. The file is ASCII.
