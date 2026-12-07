use super::*;
use crate::cursor::ScopeIncarnation;

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

fn eligible(scopes: &[CursorScope]) -> Vec<(CursorScope, ScopeIncarnation)> {
    scopes
        .iter()
        .enumerate()
        .map(|(i, scope)| (scope.clone(), ScopeIncarnation::for_test(i as u64)))
        .collect()
}

// The orchestrator walks the provider's discovery order, a viewed scope
// at its current epoch ahead of it and an unlisted scope behind it,
// whatever order the registry enumerated the candidates in.
#[test]
fn backfill_picks_viewed_then_discovery_order() {
    let discovered: Vec<_> = (0..12).map(|i| folder(&format!("f{i}"))).collect();
    let unlisted = folder("unlisted");
    // Reversed, unlisted first: the order a hash map might yield.
    let mut offered = vec![unlisted.clone()];
    offered.extend(discovered.iter().rev().cloned());
    let view = std::sync::Mutex::new(crate::consumer::ViewState::default());
    view.lock().unwrap().topology.discovered = discovered.clone();
    let cursors = CursorRegistry::new();
    let pick = || next_backfill_scope(eligible(&offered), &view, &cursors).map(|(s, _)| s);

    assert_eq!(pick(), Some(discovered[0].clone()));

    let viewed = discovered[7].clone();
    view.lock()
        .unwrap()
        .scopes
        .insert(viewed.clone(), cursors.lifecycle_epoch(&viewed));
    assert_eq!(pick(), Some(viewed.clone()));

    // A view asserted against an earlier lifecycle epoch no longer counts.
    cursors.bump_lifecycle_epoch(&viewed);
    assert_eq!(pick(), Some(discovered[0].clone()));

    let tail = vec![unlisted.clone(), discovered[11].clone()];
    assert_eq!(
        next_backfill_scope(eligible(&tail), &view, &cursors).map(|(s, _)| s),
        Some(discovered[11].clone())
    );
    assert_eq!(next_backfill_scope(Vec::new(), &view, &cursors), None);

    // A scope discovery lists twice ranks at its first position.
    let (inbox, archive) = (folder("inbox"), folder("archive"));
    view.lock().unwrap().topology.discovered = vec![inbox.clone(), archive.clone(), inbox.clone()];
    assert_eq!(
        next_backfill_scope(eligible(&[archive, inbox.clone()]), &view, &cursors).map(|(s, _)| s),
        Some(inbox)
    );
}
