---
name: Reddit Alerts
on:
  schedule:
    # Sunday at 2 PM Eastern Time; America/New_York handles EST/EDT automatically.
    # GitHub Actions: https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#onschedule
    # gh-aw: https://github.github.com/gh-aw/reference/schedule-syntax/#iana-timezone-field
    - cron: "0 14 * * 0"
      timezone: "America/New_York"
    # Monday, Wednesday, and Friday at 5 PM Eastern Time.
    - cron: "0 17 * * 1,3,5"
      timezone: "America/New_York"
  workflow_dispatch:
    inputs:
      mode:
        description: "Run Mode"
        required: false
        type: choice
        default: real
        options:
          - real
          - test
permissions:
  contents: read
  copilot-requests: write
timeout-minutes: 60
concurrency:
  job-discriminator: ${{ github.run_id }}
engine:
  id: copilot
  model: copilot # Aliases: https://github.github.com/gh-aw/reference/model-tables/#model-aliases
imports:
  - shared/email-report.md
tools:
  repo-memory:
    - id: third-place-alerts
      branch-name: memory/third-place-alerts
      description: "Durable state for third-place Reddit alert dedupe."
      file-glob:
        - "reddit/*.json"
      allowed-extensions: [".json"]
      max-file-size: 5242880
      max-file-count: 1
      max-patch-size: 524288
      create-orphan: true
      format-json: true
  bash:
    - "cat:*"
    - "date:*"
    - "jq:*"
    - "mkdir:*"
    - "node:*"
    - "python3:*"
    - "safeoutputs:*"
network:
  allowed:
    - defaults
    - github
    - www.google.com
safe-outputs:
  github-token: ${{ secrets.GH_AW_GITHUB_TOKEN }}
  report-failure-as-issue: false
  noop:
    max: 1
    report-as-issue: false
steps:
  # Keep feed configuration separate to stay below the GitHub Actions script limit.
  # Manual management note: These Google Alerts RSS feeds are owned and configured manually at
  # https://www.google.com/alerts (As-it-happens, Automatic sources, English, Any region,
  # All results, Deliver to RSS feed). Editing a title or query string in this file does not
  # update Google's server-side alert. Change or recreate alerts manually in Google Alerts,
  # update the feed URL and query here, and recompile reddit-alerts.lock.yml.
  - name: Write Reddit Alert Config
    run: |
      set -euo pipefail
      mkdir -p /tmp/gh-aw/agent

      node <<'NODE'
      const fs = require('fs');

      // Manually managed Google Alerts RSS feeds (https://www.google.com/alerts).
      const alertFeeds = [
        {
          family: 'brand-mentions',
          title: 'Charlotte Third Places Brand, Website, and App Mentions',
          scope: 'sitewide',
          url: 'https://www.google.com/alerts/feeds/07617352116188862934/12395306333397871062',
          query: 'site:reddit.com ("Charlotte Third Places" OR "charlottethirdplaces.com" OR "6762573563" OR "com.charlottethirdplaces.app")'
        },
        {
          family: 'third-places-study-social',
          title: 'Charlotte Third Places, Study Spots, Remote Work, and Social Leads',
          scope: 'r/Charlotte',
          url: 'https://www.google.com/alerts/feeds/07617352116188862934/16270495403105768165',
          query: 'site:reddit.com/r/Charlotte ("third place" OR "third places" OR "third space" OR "study spot" OR "study spots" OR "remote work" OR "laptop friendly" OR coworking OR "meet people")'
        },
        {
          family: 'coffee-tea-bakery-books',
          title: 'Charlotte Coffee, Cafes, Tea, Bakeries, and Bookstores',
          scope: 'r/Charlotte',
          url: 'https://www.google.com/alerts/feeds/07617352116188862934/12112252226718873439',
          query: 'site:reddit.com/r/Charlotte (coffee OR coffeeshop OR cafe OR bakery OR boba OR matcha OR "tea house" OR "tea shop" OR bookstore OR library OR "book club")'
        },
        {
          family: 'hangouts-games-markets-openings',
          title: 'Charlotte Hangouts, Games, Markets, Patios, and Openings',
          scope: 'r/Charlotte',
          url: 'https://www.google.com/alerts/feeds/07617352116188862934/2333961634069420891',
          query: 'site:reddit.com/r/Charlotte (brewery OR taproom OR "wine bar" OR "board game" OR arcade OR makerspace OR "farmers market" OR "cozy spot" OR patio OR "now open")'
        }
      ];

      fs.writeFileSync('/tmp/gh-aw/agent/reddit-alert-feeds.json', JSON.stringify(alertFeeds, null, 2));
      NODE

  - name: Collect Reddit Alert Candidates
    env:
      MODE: ${{ github.event.inputs.mode }}
    run: |
      set -euo pipefail
      mkdir -p /tmp/gh-aw/agent
      export MEMORY_DIR="/tmp/gh-aw/repo-memory/third-place-alerts"
      mkdir -p "$MEMORY_DIR/reddit"
      export MODE="${MODE:-real}"

      node <<'NODE'
      const fs = require('fs');
      const crypto = require('crypto');

      const mode = process.env.MODE || 'real';
      const memoryDir = process.env.MEMORY_DIR || '/tmp/gh-aw/repo-memory/third-place-alerts';
      const seenPath = `${memoryDir}/reddit/seen.json`;
      const outPath = '/tmp/gh-aw/agent/reddit-candidates.json';
      const logPath = '/tmp/gh-aw/agent/reddit-collection-log.json';
      const now = new Date();
      const lookbackHours = 168;
      const cutoffMs = now.getTime() - lookbackHours * 60 * 60 * 1000;
      const userAgent = 'script:charlotte-third-places-alerts:v1.0.0';
      const alertFeeds = JSON.parse(fs.readFileSync('/tmp/gh-aw/agent/reddit-alert-feeds.json', 'utf8'));
      const highValueTerms = ['third place', 'third places', 'third-place', 'third space', 'third spaces'];
      const log = { mode, started_at: now.toISOString(), feeds_total: alertFeeds.length, feeds_succeeded: 0, feeds_failed: 0, urls: [], errors: [] };

      function ensureSeenFile() {
        if (!fs.existsSync(seenPath)) fs.writeFileSync(seenPath, JSON.stringify({ items: [] }, null, 2) + String.fromCharCode(10));
      }

      function hashText(value) {
        return crypto.createHash('sha256').update(String(value || '').trim().toLowerCase()).digest('hex');
      }

      function readSeen() {
        ensureSeenFile();
        try {
          const parsed = JSON.parse(fs.readFileSync(seenPath, 'utf8'));
          return Array.isArray(parsed.items) ? parsed.items : [];
        } catch {
          return [];
        }
      }

      function decodeCodePoint(code) {
        return Number.isInteger(code) && code >= 0 && code <= 0x10ffff ? String.fromCodePoint(code) : '';
      }

      function decodeXml(value) {
        return String(value || '')
          .replaceAll('&lt;', '<')
          .replaceAll('&gt;', '>')
          .replaceAll('&quot;', '"')
          .replaceAll('&apos;', "'")
          .replaceAll('&#39;', "'")
          .replace(/&#(\d+);/g, (_match, dec) => decodeCodePoint(Number(dec)))
          .replace(/&#x([0-9a-f]+);/gi, (_match, hex) => decodeCodePoint(parseInt(hex, 16)))
          .replaceAll('&nbsp;', ' ')
          .replaceAll('&amp;', '&');
      }

      function rawTagContent(xml, tagName) {
        const match = String(xml || '').match(new RegExp(`<${tagName}\\b[^>]*>([\\s\\S]*?)<\\/${tagName}>`, 'i'));
        return match ? match[1] : '';
      }

      function stripInlineHighlightTags(html) {
        return String(html || '').replace(/<\/?(?:b|strong|em|i|mark|span|wbr)\b[^>]*>/gi, '');
      }

      function cleanAlertHtml(rawValue) {
        const html = decodeXml(rawValue).replaceAll('<![CDATA[', '').replaceAll(']]>', '');
        const withoutTags = stripInlineHighlightTags(html).replace(/<[^>]+>/g, ' ');
        return decodeXml(withoutTags).replace(/\s+/g, ' ').trim();
      }

      function extractHtmlHrefs(rawValue) {
        const html = stripInlineHighlightTags(decodeXml(rawValue));
        const hrefs = [];
        for (const match of html.matchAll(/\bhref="([^"]+)"/gi)) {
          const decoded = decodeXml(match[1]).trim();
          if (URL.canParse(decoded)) hrefs.push(decoded);
        }
        return hrefs;
      }

      function linkHref(entry) {
        const match = String(entry || '').match(/<link\b[^>]*\bhref="([^"]+)"[^>]*>/i);
        return match ? decodeXml(match[1]).trim() : '';
      }

      function normalizePermalink(value) {
        return String(value || '').replace(/\/+$/, '').toLowerCase();
      }

      function isSeen(candidate, seenItems) {
        const candidateLink = normalizePermalink(candidate.permalink);
        if (candidate.mention_matches?.length) {
          return seenItems.some((item) => item.id === candidate.id || (item.source_query_family === 'brand-mentions' && candidateLink && normalizePermalink(item.permalink) === candidateLink && item.text_hash === candidate.text_hash));
        }
        return seenItems.some((item) => item.id === candidate.id || (candidateLink && normalizePermalink(item.permalink) === candidateLink) || item.text_hash === candidate.text_hash);
      }

      function findBrandMentions(value) {
        const text = decodeXml(stripInlineHighlightTags(decodeXml(String(value || ''))));
        const matches = new Map();
        const name = text.replace(/[*_`]/g, '').match(/\bCharlotte[\s-]+Third[\s-]+Places\b/i);
        if (name) matches.set('name', { type: 'name', value: name[0].replace(/\s+/g, ' ') });
        for (const match of text.matchAll(/https?:\/\/[^\s<>"']+|(?<![\w.-])(?:www\.)?charlottethirdplaces\.com(?![\w-]|\.[\w-])(?:[/?#][^\s<>"']*)?/gi)) {
          const raw = match[0].replace(/[)\],.;!?]+$/, '');
          const absolute = /^https?:\/\//i.test(raw) ? raw : `https://${raw}`;
          if (!URL.canParse(absolute)) continue;
          const url = new URL(absolute);
          const host = url.hostname.replace(/\.$/, '').toLowerCase();
          let type;
          if (host === 'charlottethirdplaces.com' || host === 'www.charlottethirdplaces.com') type = 'website';
          if (host === 'apps.apple.com' && /\/id6762573563(?:\/|$)/.test(url.pathname)) type = 'ios-app';
          if (host === 'play.google.com' && url.pathname === '/store/apps/details' && url.searchParams.get('id') === 'com.charlottethirdplaces.app') type = 'android-app';
          if (type && !matches.has(type)) matches.set(type, { type, value: url.toString() });
        }
        return [...matches.values()];
      }

      function withBrandMentions(candidate, text) {
        const matches = findBrandMentions(text);
        return { ...candidate, mention_matches: matches, relevance_score: matches.length ? 200 : candidate.relevance_score };
      }

      function scoreCandidate(text, isComment, titleMatch) {
        const lower = String(text || '').toLowerCase();
        if (highValueTerms.some((term) => lower.includes(term))) return 100;
        if (isComment) return 80;
        if (titleMatch) return 70;
        return 60;
      }

      function isGoogleUrl(url) {
        return /(^|\.)google\.[a-z.]+$/i.test(url.hostname.replace(/\.$/, ''));
      }

      function unwrapRedditUrl(rawHref, scope = 'r/Charlotte') {
        if (!rawHref || !URL.canParse(rawHref)) return null;
        let url = new URL(rawHref);
        for (let depth = 0; depth < 5; depth += 1) {
          if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password) return null;
          if (!isGoogleUrl(url) || url.pathname !== '/url') break;
          const destination = url.searchParams.get('url') || url.searchParams.get('q');
          if (!destination || !URL.canParse(destination)) return null;
          url = new URL(destination);
        }
        if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || isGoogleUrl(url)) return null;
        const host = url.hostname.replace(/\.$/, '').toLowerCase();
        if (host !== 'reddit.com' && !host.endsWith('.reddit.com')) return null;
        const translated = url.searchParams.get('tl');
        if (translated && !/^en(?:-|$)/i.test(translated)) return null;

        url.protocol = 'https:';
        url.hostname = 'www.reddit.com';
        url.search = '';
        url.hash = '';

        let subreddit = null;
        let postId = null;
        let commentId = null;
        const subMatch = url.pathname.match(/^\/r\/([^/]+)(?:\/comments\/([^/]+)(?:\/(?:comment\/([^/]+)|[^/]+\/([^/]+)))?)?(?:\/|$)/i);
        if (subMatch) {
          subreddit = subMatch[1] || null;
          postId = subMatch[2] || null;
          commentId = subMatch[3] || subMatch[4] || null;
        } else {
          const shortMatch = url.pathname.match(/^\/comments\/([^/]+)(?:\/(?:comment\/([^/]+)|[^/]+\/([^/]+)))?(?:\/|$)/i);
          if (shortMatch) {
            postId = shortMatch[1] || null;
            commentId = shortMatch[2] || shortMatch[3] || null;
          }
        }

        if (scope === 'r/Charlotte') {
          if (String(subreddit || '').toLowerCase() !== 'charlotte') return null;
          if (!/^\/r\/charlotte\/.+/i.test(url.pathname)) return null;
        } else if (url.pathname === '/' || /^\/r\/[^/]+\/?$/i.test(url.pathname)) {
          return null;
        }

        if (postId && !url.pathname.endsWith('/')) url.pathname += '/';
        return { permalink: url.toString(), subreddit, post_id: postId, comment_id: commentId };
      }

      function parseAlertEntry(entryXml, feed) {
        const target = unwrapRedditUrl(linkHref(entryXml), feed.scope);
        if (!target) return null;

        const rawCreated = cleanAlertHtml(rawTagContent(entryXml, 'published') || rawTagContent(entryXml, 'updated'));
        let createdAt = now.toISOString();
        if (rawCreated) {
          const parsedMs = Date.parse(rawCreated);
          if (Number.isNaN(parsedMs) || parsedMs < cutoffMs) return null;
          createdAt = new Date(parsedMs).toISOString();
        }

        const entryId = cleanAlertHtml(rawTagContent(entryXml, 'id'));
        const rawTitle = rawTagContent(entryXml, 'title');
        const rawContent = rawTagContent(entryXml, 'content') || rawTagContent(entryXml, 'summary');
        const title = cleanAlertHtml(rawTitle);
        const text = cleanAlertHtml(rawContent);
        const hrefs = extractHtmlHrefs(rawContent);
        const outboundUrl = hrefs.find((href) => {
          const host = new URL(href).hostname.replace(/\.$/, '').toLowerCase();
          return host !== 'reddit.com' && !host.endsWith('.reddit.com') && !/(^|\.)google\.[a-z.]+$/i.test(host);
        }) || null;

        const baseScore = scoreCandidate([title, text].join(' '), Boolean(target.comment_id), Boolean(title));
        const mentionInput = [target.comment_id ? '' : title, text, ...hrefs].join(' ');
        const candidate = withBrandMentions({
          id: null,
          post_id: target.post_id,
          comment_id: target.comment_id,
          permalink: target.permalink,
          created_at: createdAt,
          author: null,
          score: null,
          title: title || 'Reddit Alert',
          text,
          outbound_url: outboundUrl,
          source_query_family: feed.family,
          source_feed_title: feed.title,
          source_kind: 'google-alerts-rss',
          source_url: feed.url,
          text_hash: hashText([title, text].join(' ')),
          relevance_score: baseScore
        }, mentionInput);

        if (feed.family === 'brand-mentions' && candidate.mention_matches.length === 0) return null;
        if (candidate.mention_matches.length > 0) {
          candidate.source_query_family = 'brand-mentions';
          candidate.id = target.comment_id
            ? `t1_${target.comment_id}`
            : `ga_${hashText(entryId || [target.permalink, text].join('|')).slice(0, 20)}`;
        } else {
          candidate.id = target.comment_id
            ? `t1_${target.comment_id}`
            : (target.post_id ? `t3_${target.post_id}` : `ga_${hashText(target.permalink).slice(0, 20)}`);
        }
        return candidate;
      }

      async function fetchWithRetry(url) {
        const delays = [0, 5000, 12000];
        let lastError = null;
        for (let attempt = 0; attempt < delays.length; attempt += 1) {
          if (delays[attempt] > 0) await new Promise((resolve) => setTimeout(resolve, delays[attempt] + Math.floor(Math.random() * 1000)));
          try {
            const controller = new AbortController();
            const timeout = setTimeout(() => controller.abort(), 30000);
            const response = await fetch(url, { headers: { 'User-Agent': userAgent }, signal: controller.signal });
            clearTimeout(timeout);
            const body = await response.text();
            if (response.ok) return { ok: true, status: response.status, body };
            lastError = { status: response.status, body: body.slice(0, 500) };
            const retryAfter = Number(response.headers.get('retry-after') || 0);
            if (retryAfter > 0 && attempt < delays.length - 1) await new Promise((resolve) => setTimeout(resolve, Math.min(retryAfter * 1000, 90000)));
          } catch (error) {
            lastError = { status: 'network', body: String(error.message || error) };
          }
        }
        return { ok: false, error: lastError };
      }

      async function collectAlertFeed(feed) {
        log.urls.push(feed.url);
        const response = await fetchWithRetry(feed.url);
        if (!response.ok) {
          log.feeds_failed += 1;
          log.errors.push({ family: feed.family, title: feed.title, url: feed.url, rss_error: response.error });
          return [];
        }
        if (!/<feed\b/i.test(response.body)) {
          log.feeds_failed += 1;
          log.errors.push({ family: feed.family, title: feed.title, url: feed.url, rss_error: { status: response.status, body: 'Response is not an Atom feed.' } });
          return [];
        }
        log.feeds_succeeded += 1;
        return response.body
          .split(/<entry\b[^>]*>/i)
          .slice(1)
          .map((chunk) => parseAlertEntry(chunk.split(/<\/entry>/i)[0] || '', feed))
          .filter(Boolean);
      }

      async function main() {
        ensureSeenFile();
        if (mode === 'test') {
          fs.writeFileSync(outPath, JSON.stringify({
            mode,
            test: true,
            generated_at: now.toISOString(),
            candidates: [{
              id: 'fixture_reddit_third_place',
              post_id: 'test',
              comment_id: null,
              permalink: 'https://www.reddit.com/r/Charlotte/',
              created_at: now.toISOString(),
              author: null,
              score: null,
              title: 'Test: Looking for a cozy third place near Plaza Midwood',
              text: 'Synthetic test candidate for validating the Third Place Reddit Alerts email path.',
              source_query_family: 'third-places-study-social',
              source_feed_title: 'Charlotte Third Places, Study Spots, Remote Work, and Social Leads',
              source_kind: 'test',
              source_url: null,
              text_hash: hashText('fixture_reddit_third_place'),
              mention_matches: [],
              relevance_score: 100
            }]
          }, null, 2));
          fs.writeFileSync(logPath, JSON.stringify(log, null, 2));
          return;
        }
        const seen = readSeen();
        const all = [];
        for (const feed of alertFeeds) {
          all.push(...await collectAlertFeed(feed));
        }
        const byPermalink = new Map();
        for (const item of all) {
          const key = normalizePermalink(item.permalink) || item.id || item.text_hash;
          if (!key) continue;
          const existing = byPermalink.get(key);
          if (!existing || existing.relevance_score < item.relevance_score || (existing.relevance_score === item.relevance_score && item.source_query_family === 'brand-mentions')) {
            byPermalink.set(key, item);
          }
        }
        const candidates = [...byPermalink.values()]
          .filter((item) => !isSeen(item, seen))
          .sort((a, b) => (b.relevance_score - a.relevance_score) || (Date.parse(b.created_at || 0) - Date.parse(a.created_at || 0)))
          .slice(0, 200);
        fs.writeFileSync(outPath, JSON.stringify({
          mode,
          test: false,
          generated_at: now.toISOString(),
          lookback_hours: lookbackHours,
          feeds: alertFeeds.map(({ family, title, scope, query, url }) => ({ family, title, scope, query, url })),
          candidates
        }, null, 2));
        fs.writeFileSync(logPath, JSON.stringify(log, null, 2));
      }

      main().catch((error) => {
        log.errors.push({ fatal: error.message, stack: error.stack });
        fs.writeFileSync(logPath, JSON.stringify(log, null, 2));
        fs.writeFileSync(outPath, JSON.stringify({ mode, test: false, generated_at: now.toISOString(), candidates: [], error: error.message }, null, 2));
      });
      NODE
---

## Reddit Alerts

You monitor `r/Charlotte` for third-place leads and monitor posts and comments across Reddit for Charlotte Third Places mentions.

Candidates are collected from four manually managed Google Alerts Atom RSS feeds configured at `https://www.google.com/alerts` (not from `www.reddit.com` directly, which blocks unauthenticated requests). Because entries come from Google Alerts, `text` contains the indexed post or comment snippet rather than the full thread. Do not attempt to fetch `www.reddit.com` URLs directly.

## Required Inputs

Read these files first:

- `/tmp/gh-aw/agent/reddit-candidates.json`
- `/tmp/gh-aw/agent/reddit-collection-log.json`
- `/tmp/gh-aw/repo-memory/third-place-alerts/reddit/seen.json`

## Test Rules

If `mode` is `test`, send exactly one test email using `send_email_report`, then call no other safe-output tool. Do not update repo memory in test mode.

## Brand Mentions

Candidates with a non-empty `mention_matches` array are always relevant. Include positive, negative, and neutral mentions of:

- The name `Charlotte Third Places`.
- `charlottethirdplaces.com`, with or without `www`, including all paths.
- The iOS app, identified by `apps.apple.com` and app ID `6762573563`.
- The Android app, identified by `play.google.com` and package ID `com.charlottethirdplaces.app`.

Do not require a place recommendation, a Charlotte subreddit, or any other lead category for these matches. Use the Reddit permalink and the evidence in `mention_matches`.

Put mentions first in a `Charlotte Third Places Mentions` section. Fill the existing 20-item report limit with mentions before ordinary leads. Only add items to memory if the email includes them. Any remaining items must stay eligible for a later run.

Mention checks use the existing workflow schedule and a seven-day lookback window across the Google Alerts RSS feeds. Google indexing lag or a feed error can prevent complete coverage. If the collection log reports a feed error while at least one feed succeeded, include a short coverage note in the report or `noop` reason.

## Relevance Rules

Other Reddit candidates must match at least one of these exact categories:

- Requests for coffee shops, cafes, tea shops, bakeries, bookstores, libraries, markets, community spaces, study spots, remote-work spots, quiet/cozy hangouts, creative spaces, game/social hobby spaces, or places to meet people.
- Chatter about new or upcoming third-place openings.
- Comments that recommend a place or reveal unmet demand for a kind of third place.
- Restaurant/bar chatter only when it includes one of these third-place signals: coffee/cafe/tea/bakery/dessert, brewery/taproom/wine bar/bottle shop, bookstore/library, market, coworking/workspace, board games/games/arcade, live music/events, patio/hangout/cozy/quiet, laptop/Wi-Fi/study/work, community/meetup/group language, or a named neighborhood gathering-place angle.

Not relevant:

- Generic crime, politics, sports, weather, traffic, or unrelated local news.
- Restaurants/bars that only mention a meal, menu item, chef, lawsuit, price, health score, or generic dining experience without any third-place signal.
- Old/repeated items already in memory.

## Email Requirements

If relevant new items exist, call `send_email_report` with:

- `subject`: `Third Place Reddit Alerts - YYYY-MM-DD`
- `text_body`: a plain text report with the same items.

Formatting rules:

- Do not provide `html_body`; the shared email job generates HTML from `text_body`.
- `text_body` must be readable plain text. Do not include HTML tags, `<!doctype html>`, `(!doctype html)`, pseudo-tags like `(div ...)`, or Markdown table formatting.
- Simple Markdown headings, bullets, bold, italic, and links are allowed in `text_body` because the shared email job renders them deterministically.

Include at most 20 items. Rank items in this order:

1. Charlotte Third Places mentions identified by `mention_matches`.
2. Exact `third place` / `third space` matches.
3. Openings, now-open items, reopens, and new locations.
4. Closings, rebrands, expansions, and renovations.
5. Requests for recommendations, unmet-demand posts, and recommendation comments.
6. Reviews, spotlights, features, recurring events, and community/creative-scene leads.
7. Everything else that still passed relevance.

Each item must include title, source/permalink, why it matters, and matched evidence.

## Repo Memory Update

After calling `send_email_report` in real mode, update `/tmp/gh-aw/repo-memory/third-place-alerts/reddit/seen.json` with only the relevant notified items. Keep this shape:

```json
{
  "items": [
    {
      "id": "t3_example",
      "permalink": "https://www.reddit.com/r/Charlotte/comments/example/",
      "title": "Example",
      "text_hash": "sha256",
      "first_seen_at": "2026-07-07T00:00:00.000Z",
      "last_notified_at": "2026-07-07T00:00:00.000Z",
      "source_query_family": "coffee-tea-bakery-books"
    }
  ]
}
```

Prune entries older than 90 days based on `last_notified_at` when present, otherwise `first_seen_at`. Keep at most 10,000 entries.

If all configured Google Alerts feeds failed (`feeds_succeeded === 0` in `/tmp/gh-aw/agent/reddit-collection-log.json`) and `candidates` is empty, call `report_incomplete` with a short summary of the feed errors and do not update repo memory.

Otherwise, if there are no relevant new items, call `noop` with a short reason and do not update repo memory.
