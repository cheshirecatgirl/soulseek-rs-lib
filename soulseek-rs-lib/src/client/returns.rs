//! Going back to a peer whose connection closed with something still owed.
//!
//! A peer is reached over whichever control connection exists at that
//! moment, and peers race two of them, one direct and one the server
//! brokers, and close the loser. What was written to the loser goes with
//! it: a listing asked for, a download asked for, an upload offered. The
//! close reads as clean or as an error depending on which side wrote last,
//! so neither says the peer has gone. Only failing to reach it again does.
//!
//! So a close with something owed is answered by going back: over the
//! connection that remains, or over a new one. What the peer had not
//! acknowledged is sent again, and only when the peer cannot be reached
//! does anything fail. A peer that keeps closing is given a new
//! connection a bounded number of times.

use super::upload_queue::UploadOffer;
use super::{
    Arc, Client, ClientContext, DownloadStatus, Duration, Instant, RwLock,
    RwLockExt, ServerMessage, debug,
};
use crate::actor::peer_actor::PeerMessage;
use crate::message::server::MessageFactory;

/// How many times within [`RETURN_WINDOW`] a new connection is made to go
/// back to a peer.
const RETURNS: u8 = 2;
const RETURN_WINDOW: Duration = Duration::from_mins(1);

/// The times a peer has been gone back to lately.
pub(super) struct Return {
    since: Instant,
    times: u8,
    /// A new connection was asked for and has neither come nor failed.
    awaited: bool,
}

/// What a peer had been sent and had not acknowledged.
#[derive(Default)]
struct Unheard {
    listing: bool,
    downloads: Vec<String>,
    offers: Vec<UploadOffer>,
}

impl Unheard {
    const fn is_empty(&self) -> bool {
        !self.listing && self.downloads.is_empty() && self.offers.is_empty()
    }
}

impl ClientContext {
    /// What `username` was sent and has not acknowledged: a listing still
    /// awaited, a download they have given no place in their queue, an
    /// offer they have not answered.
    fn unheard_by(&self, username: &str, now: Instant) -> Unheard {
        let listing = self
            .pending_browses
            .get(username)
            .is_some_and(|deadline| *deadline > now);
        let downloads = self
            .get_downloads()
            .iter()
            .filter(|download| {
                download.username == username
                    && matches!(download.status, DownloadStatus::Queued)
                    && download.queue_position.is_none()
            })
            .map(|download| download.filename.clone())
            .collect();
        let offers = self
            .uploads
            .iter()
            .filter(|(_, job)| {
                job.downloader == username && job.offered.is_some()
            })
            .map(|(&token, job)| UploadOffer {
                requester_key: username.to_string(),
                token,
                virtual_path: job.virtual_path.clone(),
                size: job.size,
            })
            .collect();
        Unheard {
            listing,
            downloads,
            offers,
        }
    }

    /// Whether anything at all is under way with `username`: a download
    /// waiting on them, or a file of ours they wait for or were offered.
    fn owes(&self, username: &str) -> bool {
        self.get_downloads().iter().any(|download| {
            download.username == username
                && matches!(download.status, DownloadStatus::Queued)
        }) || self
            .upload_queue
            .iter()
            .any(|job| job.downloader == username)
            || self.uploads.values().any(|job| job.downloader == username)
    }

    /// Count one more return to `username`, unless they have had their
    /// share for now.
    fn take_return(&mut self, username: &str, now: Instant) -> bool {
        self.returns.retain(|_, back| {
            now.saturating_duration_since(back.since) < RETURN_WINDOW
        });
        let back = self.returns.entry(username.to_string()).or_insert(Return {
            since: now,
            times: 0,
            awaited: false,
        });
        if back.times >= RETURNS {
            return false;
        }
        back.times += 1;
        true
    }

    /// A connection to `username` is up: the return, if there was one, has
    /// arrived.
    pub(super) fn returned(&mut self, username: &str) {
        if let Some(back) = self.returns.get_mut(username) {
            back.awaited = false;
        }
    }

    /// `username` could not be reached. Whether that was the answer to
    /// going back to them, in which case what their close was forgiven is
    /// now due.
    pub(super) fn end_return(&mut self, username: &str) -> bool {
        self.returns
            .get_mut(username)
            .is_some_and(|back| std::mem::take(&mut back.awaited))
    }
}

impl Client {
    /// Go back to `username` after a connection to them closed, `lost`
    /// when it closed with an error. Says whether the peer is still taken
    /// to be there: a connection to them remains, or one is being made.
    /// When it says no, the caller treats the peer as gone.
    pub(super) fn go_back(
        client_context: &Arc<RwLock<ClientContext>>,
        username: &str,
        lost: bool,
    ) -> bool {
        let now = Instant::now();
        let Ok(mut ctx) = client_context.write_safe() else {
            return false;
        };
        let registry = ctx
            .peer_registry
            .clone()
            .filter(|registry| registry.contains(username));
        let live = registry.is_some();
        let unheard = ctx.unheard_by(username, now);
        // An error with no connection left may be the peer leaving, so it
        // is gone back to for anything under way, to find out. Otherwise
        // only for what was sent and may not have arrived.
        let wanted =
            !unheard.is_empty() || (lost && !live && ctx.owes(username));
        if !wanted {
            return live;
        }
        // Over a connection that is up, sending again costs a message for
        // each close and no more, so it is not counted. A new connection
        // is: a peer that keeps closing is not followed forever.
        if !live && !ctx.take_return(username, now) {
            return false;
        }
        debug!("[client] going back to {} after a close", username);
        // An offer about to be sent again has its whole wait once more.
        for offer in &unheard.offers {
            if let Some(job) = ctx.uploads.get_mut(&offer.token) {
                job.offered = Some(now);
            }
        }
        if let Some(registry) = registry {
            drop(ctx);
            if unheard.listing {
                let _ = registry.send_to_peer(
                    username,
                    PeerMessage::SendMessage(
                        MessageFactory::build_get_share_file_list(),
                    ),
                );
            }
            for filename in unheard.downloads {
                let _ = registry.queue_upload(username, filename);
            }
            for offer in unheard.offers {
                let _ = registry.send_to_peer(
                    username,
                    PeerMessage::ServeUpload {
                        token: offer.token,
                        filename: offer.virtual_path,
                        size: offer.size,
                    },
                );
            }
            return true;
        }
        // Nobody to send on. Everything waits for the connection: the
        // listing and the offers are kept here, and every download still
        // queued with a peer is asked for again when one comes up.
        if unheard.listing {
            ctx.queue_peer_message(
                username,
                MessageFactory::build_get_share_file_list(),
            );
        }
        for offer in unheard.offers {
            ctx.hold_offer(offer);
        }
        if let Some(back) = ctx.returns.get_mut(username) {
            back.awaited = true;
        }
        let server = ctx.server_sender.clone();
        drop(ctx);
        if let Some(server) = server {
            let _ = server
                .send(ServerMessage::GetPeerAddress(username.to_string()));
        }
        true
    }
}
