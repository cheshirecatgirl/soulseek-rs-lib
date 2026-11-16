//! A connection closing with something still owed to its peer.
//!
//! Peers race two control connections and close the loser, and what was
//! written to the loser goes with it. A close therefore sends the client
//! back to the peer, and fails nothing until the peer cannot be reached.

use super::*;
use crate::actor::ActorSystem;
use crate::peer::{ConnectionType, Peer};
use std::io::Read;
use std::net::{TcpListener, TcpStream};

/// A client whose operations loop runs, with the server's side in hand.
struct Rig {
    client: Client,
    ops: Sender<ClientOperation>,
    server: Receiver<ServerMessage>,
    fence: u32,
}

impl Rig {
    fn new() -> Self {
        let client = Client::new("test-user", "test-password");
        let (ops, ops_rx) = mpsc::channel();
        Client::listen_to_client_operations(
            ops_rx,
            client.context.clone(),
            "me".to_string(),
        );
        let (sender, server) = mpsc::channel();
        client.context.write().unwrap().server_sender = Some(sender);
        Self {
            client,
            ops,
            server,
            fence: 0,
        }
    }

    /// Close connection `id` to `username`, and wait until it is handled:
    /// the loop is serial, so once the fence after it is visible, it is.
    fn close(&mut self, id: u64, username: &str, lost: bool) {
        let error = lost.then_some(crate::error::SoulseekRs::NotConnected);
        self.ops
            .send(ClientOperation::PeerDisconnected(
                id,
                username.to_string(),
                error,
            ))
            .unwrap();
        self.fence += 1;
        self.ops
            .send(ClientOperation::OwnPrivileges(self.fence))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.client.own_privilege_seconds() != Some(self.fence) {
            assert!(Instant::now() < deadline, "ops loop never caught up");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// How often `username`'s address has been asked for since last asked.
    fn addresses_asked(&self, username: &str) -> usize {
        self.server
            .try_iter()
            .filter(|message| {
                matches!(message, ServerMessage::GetPeerAddress(name) if name == username)
            })
            .count()
    }

    fn queue(
        &self,
        username: &str,
        filename: &str,
        token: u32,
    ) -> Receiver<DownloadStatus> {
        let (sender, receiver) = mpsc::channel();
        self.client.context.write().unwrap().add_download(download(
            username,
            filename,
            token,
            DownloadStatus::Queued,
            sender,
        ));
        receiver
    }

    fn status(&self, token: u32) -> DownloadStatus {
        self.client
            .context
            .read()
            .unwrap()
            .get_download_by_token(token)
            .map_or(DownloadStatus::Failed(None), |download| {
                download.status.clone()
            })
    }

    /// Have `username` wait for `files` of ours, with one upload slot, so
    /// the first is offered and the rest queue behind it.
    fn wanted_by(&self, username: &str, files: &[&str]) -> Vec<u32> {
        self.client.set_upload_slots(1);
        let mut ctx = self.client.context.write().unwrap();
        for file in files {
            ctx.enqueue_upload(
                username,
                file,
                std::path::PathBuf::from("/tmp/f.mp3"),
                4096,
            );
        }
        let mut next = 40;
        ctx.pump_uploads(|| {
            next += 1;
            next
        })
        .1
        .into_iter()
        .map(|offer| offer.token)
        .collect()
    }
}

#[test]
fn a_listing_whose_connection_closes_is_asked_for_again() {
    let mut rig = Rig::new();
    rig.client
        .context
        .write()
        .unwrap()
        .mark_browse_pending("amy");

    // A clean close is enough: the request is gone either way.
    for id in 1..=3 {
        rig.close(id, "amy", false);
    }
    assert_eq!(
        rig.client
            .context
            .write()
            .unwrap()
            .take_peer_messages("amy")
            .len(),
        2,
        "asked again for each close, up to the limit and no further"
    );
    assert_eq!(rig.addresses_asked("amy"), 2, "and their address with each");

    // Somebody else's connection closing asks nothing of amy, and neither
    // does hers once the listing has come.
    rig.client
        .context
        .write()
        .unwrap()
        .mark_browse_pending("bob");
    rig.client
        .context
        .write()
        .unwrap()
        .store_browse_result("bob".to_string(), Vec::new());
    rig.close(9, "bob", false);
    rig.close(10, "cat", false);
    assert_eq!(rig.addresses_asked("bob"), 0);
    assert!(
        rig.client
            .context
            .write()
            .unwrap()
            .take_peer_messages("bob")
            .is_empty()
    );
}

#[test]
fn a_download_not_yet_acknowledged_outlives_the_close_it_was_asked_over() {
    let mut rig = Rig::new();
    let heard = rig.queue("amy", "song.flac", 7);

    // An error says no more than a clean close does: asked for again
    // either way, over a new connection, and not failed.
    rig.close(1, "amy", true);
    rig.close(2, "amy", false);
    assert_eq!(rig.addresses_asked("amy"), 2);
    assert!(matches!(rig.status(7), DownloadStatus::Queued));
    assert!(heard.try_recv().is_err(), "nothing was said to have failed");

    // A peer that goes on closing is taken at its word in the end.
    rig.close(3, "amy", true);
    assert_eq!(rig.addresses_asked("amy"), 0);
    assert!(matches!(
        heard.try_recv(),
        Ok(DownloadStatus::Failed(Some(reason))) if reason == "The upload failed on the other side"
    ));
}

#[test]
fn a_download_with_a_place_in_the_queue_is_left_waiting() {
    let mut rig = Rig::new();
    let _heard = rig.queue("amy", "song.flac", 7);
    assert!(
        rig.client
            .context
            .write()
            .unwrap()
            .downloads
            .update_queue_position("amy", "song.flac", 3)
    );

    // They have it: a peer tidying an idle connection while we wait is
    // not followed.
    rig.close(1, "amy", false);
    assert_eq!(rig.addresses_asked("amy"), 0);
    assert!(matches!(rig.status(7), DownloadStatus::Queued));
}

#[test]
fn an_unanswered_offer_is_sent_again_on_the_next_connection() {
    let mut rig = Rig::new();
    let offered = rig.wanted_by("amy", &["@@share\\a.mp3", "@@share\\b.mp3"]);
    assert_eq!(offered.len(), 1, "one slot, one offer");

    rig.close(1, "amy", false);
    assert_eq!(rig.addresses_asked("amy"), 1);
    let mut ctx = rig.client.context.write().unwrap();
    let held = ctx.take_held_offers("amy");
    assert_eq!(
        held.iter().map(|offer| offer.token).collect::<Vec<_>>(),
        offered,
        "the offer waits for the connection"
    );
    assert_eq!(
        ctx.place_in_queue("amy", "@@share\\b.mp3"),
        Some(1),
        "and what was queued behind it stays"
    );

    // Answered, it is nobody's to send again.
    ctx.mark_offer_answered(offered[0]);
    drop(ctx);
    rig.close(2, "amy", false);
    assert_eq!(rig.addresses_asked("amy"), 0);
    assert!(
        rig.client
            .context
            .write()
            .unwrap()
            .take_held_offers("amy")
            .is_empty()
    );
}

#[test]
fn what_a_peer_queued_is_kept_until_they_cannot_be_reached() {
    let mut rig = Rig::new();
    rig.wanted_by("amy", &["@@share\\a.mp3", "@@share\\b.mp3"]);
    let place = |rig: &Rig| {
        rig.client
            .context
            .read()
            .unwrap()
            .place_in_queue("amy", "@@share\\b.mp3")
    };

    // An error close is gone back from, not believed.
    rig.close(1, "amy", true);
    assert_eq!(rig.addresses_asked("amy"), 1);
    assert_eq!(place(&rig), Some(1));

    // Not being there when gone back to is what frees their slots.
    Client::fail_queued_downloads(&rig.client.context, "amy");
    assert_eq!(place(&rig), None);
    assert!(rig.client.context.write().unwrap().has_free_upload_slot());
}

#[test]
fn an_unreachable_peer_nobody_went_back_to_keeps_their_queue() {
    let rig = Rig::new();
    rig.wanted_by("amy", &["@@share\\a.mp3", "@@share\\b.mp3"]);

    // A dial that failed on its own says nothing about what they queued
    // over a connection that may still be up.
    Client::fail_queued_downloads(&rig.client.context, "amy");
    assert_eq!(
        rig.client
            .context
            .read()
            .unwrap()
            .place_in_queue("amy", "@@share\\b.mp3"),
        Some(1)
    );
}

#[test]
fn a_peer_past_going_back_to_is_taken_as_gone() {
    let mut rig = Rig::new();
    rig.wanted_by("amy", &["@@share\\a.mp3", "@@share\\b.mp3"]);

    for id in 1..=2 {
        rig.close(id, "amy", true);
    }
    assert_eq!(rig.addresses_asked("amy"), 2);
    rig.close(3, "amy", true);
    assert_eq!(rig.addresses_asked("amy"), 0);
    let ctx = rig.client.context.read().unwrap();
    assert_eq!(ctx.place_in_queue("amy", "@@share\\b.mp3"), None);
    assert!(ctx.has_free_upload_slot());
}

/// A registered connection to `name`, and the peer's end of it.
fn connected(rig: &Rig, name: &str) -> TcpStream {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stream = TcpStream::connect(addr).unwrap();
    stream.set_nonblocking(true).unwrap();
    let far_end = listener.accept().unwrap().0;
    let peer = Peer::new(
        name.to_string(),
        ConnectionType::P,
        "127.0.0.1".to_string(),
        u32::from(addr.port()),
        None,
        0,
        0,
        0,
    );
    let registry = PeerRegistry::new(
        Arc::new(ActorSystem::new()),
        rig.ops.clone(),
        "me".to_string(),
    );
    registry.register_peer(peer, Some(stream), None).unwrap();
    rig.client.context.write().unwrap().peer_registry = Some(registry);
    far_end
}

/// Read peer messages from `far_end` until one with `code` arrives, and
/// give back what follows the code.
fn message_with(far_end: &mut TcpStream, code: u32) -> Vec<u8> {
    far_end
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    loop {
        let mut word = [0u8; 4];
        far_end.read_exact(&mut word).expect("a message in time");
        let mut body = vec![0u8; u32::from_le_bytes(word) as usize];
        far_end.read_exact(&mut body).unwrap();
        if body.len() >= 4 && body[..4] == code.to_le_bytes() {
            return body[4..].to_vec();
        }
    }
}

#[test]
fn a_close_with_another_connection_up_is_answered_over_it() {
    let mut rig = Rig::new();
    let mut amy = connected(&rig, "amy");
    let heard = rig.queue("amy", "song.flac", 7);

    // The connection that closed is not the one registered: the loser of
    // the race going, with an error, while the winner stands.
    rig.close(u64::MAX, "amy", true);

    let asked = message_with(&mut amy, 43);
    assert_eq!(&asked[4..], b"song.flac", "asked for again where they are");
    assert_eq!(rig.addresses_asked("amy"), 0, "no new connection needed");
    assert!(matches!(rig.status(7), DownloadStatus::Queued));
    assert!(heard.try_recv().is_err());

    // And with nothing left to send, an error beside a live connection
    // still fails nothing.
    for id in 1..=3 {
        rig.close(u64::MAX - id, "amy", true);
    }
    assert!(matches!(rig.status(7), DownloadStatus::Queued));
}
