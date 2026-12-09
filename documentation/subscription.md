# Subscribe to spoiler protection

The [spoiler labeler profile](https://bsky.app/profile/210-spoilerlabel-1.bsky.social)
offers the **Spoiler** label for entertainment content. You need a Bluesky
account to subscribe.

## Subscribe

1. Sign in to Bluesky web and open the labeler profile.
2. Select **Subscribe to Labeler**. The button changes to **Unsubscribe**.
3. Under **Labels**, choose **Warn** for **Spoiler**. You can also choose
   **Off** or **Hide** according to your preference.
4. Check your moderation settings to find the subscribed labeler.

## Unsubscribe

Open the same labeler profile and select **Unsubscribe**. Refresh and check
moderation settings to confirm the service was removed. Its labels should no
longer affect your browsing after the change takes effect.

## Tested behavior and limitations

On 2026-12-08, a tester reported that subscription appeared in moderation
settings and persisted through refresh and signing out and back in. With
**Warn** selected, the [controlled test post](https://bsky.app/profile/raulrazo.bsky.social/post/3n3xfepqx3k2l)
showed a **Spoiler** badge in its direct post view. The tester reported that
after unsubscribing and refreshing, the subscription disappeared and the
service's labels no longer affected the post and feed. Screenshots show the
subscribed labeler and **Warn** selection, and the same post with and without
the badge; they do not independently show the refresh or sign-in steps.

- [Subscribed labeler and Warn selection](images/subscription-subscribed.png)
- [Controlled post with Spoiler badge](images/subscription-labeled-post.png)
- [Controlled post without badge after unsubscribe](images/subscription-unsubscribed-post.png)

The test used Bluesky web in Google Chrome 158.0.8127.108 (arm64). The screenshot
of the direct post shows a badge with the post text visible, not a covered post.
Presentation may differ between a feed and a direct post view, between clients,
and as settings propagate. The **Hide** setting was not tested as part of this
check; [issue #21](https://github.com/CSE210-Team05/Bluesky-SpoilerDetection/issues/21)
tracks preference-specific behavior.

The [Ozone publication evidence](ozone/ozone-publication-evidence.md) records the
2026-12-05 controlled publication, the source DID and exact post URI/CID, and a
separate subscriber observation. The service is a temporary demo; availability
can change. The pipeline's keyword detector is a prototype, so this service
does not guarantee detection of every spoiler or absence of false positives.
