const assert = require('node:assert/strict');
const crypto = require('node:crypto');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
const vm = require('node:vm');

const root = path.join(__dirname, '..');
const workflow = fs.readFileSync(path.join(root, '.github', 'workflows', 'news-alerts.md'), 'utf8');
const collector = [...workflow.matchAll(/^      node <<'NODE'\r?\n([\s\S]*?)^      NODE\s*$/gm)]
  .at(-1)[1].replace(/^      /gm, '');
const redditWorkflow = fs.readFileSync(path.join(root, '.github', 'workflows', 'reddit-alerts.md'), 'utf8');
const redditScripts = [...redditWorkflow.matchAll(/^      node <<'NODE'\r?\n([\s\S]*?)^      NODE\s*$/gm)]
  .map((match) => match[1].replace(/^      /gm, ''));
const redditCollector = redditScripts.at(-1);
const emailWorkflow = fs.readFileSync(path.join(root, '.github', 'workflows', 'shared', 'email-report.md'), 'utf8');
const emailScript = emailWorkflow.match(/^            script: \|\r?\n([\s\S]*?)(?=^        - name: Send Email)/m)[1]
  .replace(/^              /gm, '');
const source = { name: 'Test Publisher', site: 'publisher.example', feeds: ['https://publisher.example/feed'], urls: [] };
const seenPath = '/tmp/gh-aw/repo-memory/third-place-alerts/news/seen.json';

function memoryFs(initial) {
  const files = new Map(Object.entries(initial));
  return {
    files,
    existsSync: (file) => files.has(file),
    readFileSync: (file) => {
      assert.ok(files.has(file), `Unexpected file read: ${file}`);
      return files.get(file);
    },
    writeFileSync: (file, value) => files.set(file, value),
    mkdirSync: () => {}
  };
}

function response(body, status = 200) {
  return { ok: status >= 200 && status < 300, status, headers: { get: () => null }, text: async () => body };
}

function feed(items) {
  return `<rss><channel>${items.map((item) => `<item><title>${item.title || 'New cafe opens in Charlotte'}</title><link>${item.url.replaceAll('&', '&amp;')}</link><pubDate>${item.date || new Date().toISOString()}</pubDate></item>`).join('')}</channel></rss>`;
}

async function collect(items, { seen = [], resolve, page = '<div data-n-a-sg="signature" data-n-a-ts="1234567890">', rpcStatus = 200, rpcBody } = {}) {
  const config = {
    locationTerms: ['Charlotte'],
    googleLocationQuery: '(Charlotte)',
    subjectTerms: ['cafe'],
    actionTerms: ['opening'],
    excludedHrefParts: [],
    sources: [source],
    googleTemplates: []
  };
  const disk = memoryFs({
    '/tmp/gh-aw/agent/news-alert-config.json': JSON.stringify(config),
    [seenPath]: JSON.stringify({ items: seen })
  });
  const requests = [];
  const warnings = [];
  const context = vm.createContext({
    require: (name) => {
      if (name === 'fs') return disk;
      if (name === 'crypto') return crypto;
      throw new Error(`Unexpected module: ${name}`);
    },
    process: { env: { MODE: 'real' } },
    URL,
    URLSearchParams,
    AbortController,
    setTimeout,
    clearTimeout,
    console: { warn: (message) => warnings.push(message) },
    fetch: async (url, options) => {
      requests.push({ url, options });
      if (url === source.feeds[0]) return response(feed(items));
      if (url.startsWith('https://news.google.com/rss/articles/')) return response(page);
      assert.equal(url, 'https://news.google.com/_/DotsSplashUi/data/batchexecute');
      assert.equal(options.method, 'POST');
      const envelopes = JSON.parse(new URLSearchParams(options.body).get('f.req'))[0];
      const rows = envelopes.map((envelope) => {
        const request = JSON.parse(envelope[1]);
        assert.equal(request[0], 'garturlreq');
        return ['wrb.fr', 'Fbv4je', JSON.stringify(['garturlres', resolve?.(request[2])]), null, null, null, envelope[3]];
      }).reverse();
      return response(rpcBody ?? `)]}'\n\n${rows.map((row) => JSON.stringify([row])).join('\n')}\n`, rpcStatus);
    }
  });
  await new vm.Script(collector).runInContext(context, { timeout: 5000 });
  const output = JSON.parse(disk.files.get('/tmp/gh-aw/agent/news-candidates.json'));
  const log = JSON.parse(disk.files.get('/tmp/gh-aw/agent/news-collection-log.json'));
  assert.equal(output.error, undefined);
  assert.deepEqual(JSON.parse(disk.files.get(seenPath)), { items: seen });
  return { ...output, log, requests, warnings };
}

function redditApi(reply = () => { throw new Error('Unexpected Google Alerts feed request'); }) {
  const disk = memoryFs({ '/tmp/gh-aw/repo-memory/third-place-alerts/reddit/seen.json': '{"items":[]}' });
  new vm.Script(redditScripts[0]).runInNewContext({
    require: (name) => {
      assert.equal(name, 'fs');
      return disk;
    }
  }, { timeout: 5000 });
  const requests = [];
  const context = vm.createContext({
    require: (name) => {
      if (name === 'fs') return disk;
      if (name === 'crypto') return crypto;
      throw new Error(`Unexpected module: ${name}`);
    },
    process: { env: { MODE: 'real' } },
    URL,
    URLSearchParams,
    AbortController,
    setTimeout: (callback, delay) => {
      if (delay !== 30000) callback();
      return 0;
    },
    clearTimeout: () => {},
    console: { warn: () => {} },
    fetch: async (value) => {
      const url = new URL(value);
      assert.equal(url.hostname, 'www.google.com');
      assert.match(url.pathname, /^\/alerts\/feeds\//);
      requests.push(url);
      return reply(url);
    }
  });
  const definitions = redditCollector.slice(0, redditCollector.lastIndexOf('main().catch'));
  const api = new vm.Script(`${definitions}\n({ alertFeeds, findBrandMentions, unwrapRedditUrl, parseAlertEntry, isSeen, collectAlertFeed, main, log })`)
    .runInContext(context, { timeout: 5000 });
  return { api, disk, requests };
}

async function render(textBody, { news = true, output = true, items } = {}) {
  const disk = memoryFs(output ? {
    'agent-output.json': JSON.stringify({
      items: items ?? [{ type: 'send_email_report', subject: 'Third Place News Alerts', text_body: textBody }]
    })
  } : {});
  const outputs = {};
  const failures = [];
  const context = vm.createContext({
    require: (name) => {
      if (name === 'fs') return disk;
      if (name === 'path') return path;
      throw new Error(`Unexpected module: ${name}`);
    },
    process: { env: {
      GH_AW_AGENT_OUTPUT: 'agent-output.json',
      GITHUB_WORKFLOW_REF: `owner/repo/.github/workflows/${news ? 'news' : 'reddit'}-alerts.lock.yml@refs/heads/master`,
      RUNNER_TEMP: 'test-temp'
    } },
    URL,
    core: {
      setFailed: (message) => failures.push(message),
      setOutput: (name, value) => { outputs[name] = value; },
      info: () => {},
      warning: () => {}
    }
  });
  await new vm.Script(`(async () => {\n${emailScript}\n})()`).runInContext(context, { timeout: 5000 });
  return { outputs, failures, files: disk.files };
}

test('resolves a Google News batch by request ID and removes publisher tracking', async () => {
  const date = new Date().toISOString();
  const result = await collect([
    { title: 'Charlotte cafe opens', date, url: 'https://news.google.com/rss/articles/article_one' },
    { title: 'Charlotte library opens', date, url: 'https://news.google.com/read/article_two' }
  ], {
    resolve: (id) => `https://publisher.example/stories/${id}?utm_source=google#section`
  });
  assert.deepEqual(result.candidates.map((item) => [item.title, item.url]), [
    ['Charlotte cafe opens', 'https://publisher.example/stories/article_one'],
    ['Charlotte library opens', 'https://publisher.example/stories/article_two']
  ]);
  assert.equal(result.requests.filter((item) => item.options.method === 'POST').length, 1);
  assert.equal(result.log.errors.length, 0);
});

test('unwraps Google URL parameters and deduplicates against decoded publisher links', async () => {
  const article = 'https://publisher.example/stories/new-cafe';
  const wrapper = `https://www.google.com/url?q=${encodeURIComponent(article)}`;
  const result = await collect([
    { url: `https://www.google.com/url?url=${encodeURIComponent(wrapper)}` },
    { url: 'https://news.google.com/rss/articles/article_one' },
    { url: `${article}?utm_source=newsletter` }
  ], { resolve: () => article });
  assert.equal(result.candidates.length, 1);
  assert.equal(result.candidates[0].url, article);
});

test('omits unresolved and foreign destinations with explicit warnings', async (t) => {
  for (const [name, options] of [
    ['missing decoding fields', { page: '<html></html>' }],
    ['rate limiting', { rpcStatus: 429 }],
    ['malformed RPC response', { rpcBody: 'not JSON' }],
    ['missing RPC result', {}],
    ['another publisher', { resolve: () => 'https://other.example/story' }],
    ['publisher name in another host', { resolve: () => 'https://publisher.example.other.example/story' }],
    ['invalid protocol', { resolve: () => 'javascript:alert(1)' }],
    ['publisher homepage', { resolve: () => 'https://publisher.example/' }],
    ['Google result', { resolve: () => 'https://news.google.com/rss/articles/article_two' }]
  ]) {
    await t.test(name, async () => {
      const result = await collect([{ url: 'https://news.google.com/rss/articles/article_one' }], options);
      assert.deepEqual(result.candidates, []);
      assert.equal(result.log.errors.length, 1);
      assert.equal(result.log.errors[0].stage, 'resolve-publisher-url');
      assert.equal(result.warnings.length, 1);
    });
  }
});

test('preserves legacy title hashes and checks resolved URLs against notification history', async () => {
  const date = new Date().toISOString();
  const title = 'Charlotte cafe opens';
  const article = 'https://publisher.example/stories/new-cafe';
  const titleHash = crypto.createHash('sha256')
    .update([source.name, title, date].join('|').trim().toLowerCase()).digest('hex');
  const legacy = await collect([{ title, date, url: 'https://news.google.com/rss/articles/article_one' }], {
    seen: [{ url: 'https://news.google.com/rss/articles/old_article', title_hash: titleHash }]
  });
  assert.deepEqual(legacy.candidates, []);
  assert.equal(legacy.requests.length, 1);
  const publisherSeen = await collect([{ title, date, url: 'https://news.google.com/rss/articles/article_one' }], {
    seen: [{ url: article, title_hash: 'another-title-hash' }],
    resolve: () => article
  });
  assert.deepEqual(publisherSeen.candidates, []);
});

test('news email rejects Google URLs before any email files are written', async (t) => {
  for (const body of [
    'Article: https://news.google.com/rss/articles/article_one?oc=5',
    '[Read article](https://www.google.com/url?q=https%3A%2F%2Fpublisher.example%2Fstory)',
    '[Read article](HTTPS://NEWS.GOOGLE.COM./read/article_one)',
    'Article: https://www.google.co.uk/url?q=https%3A%2F%2Fpublisher.example%2Fstory',
    'Article: news.google.com/rss/articles/article_one',
    'Article: https://%67oogle.com/url?q=https%3A%2F%2Fpublisher.example%2Fstory'
  ]) {
    await t.test(body, async () => {
      const result = await render(body);
      assert.equal(result.failures.length, 1);
      assert.match(result.failures[0], /Google URL/);
      assert.equal(result.outputs.send, undefined);
      assert.equal(result.files.size, 1);
    });
  }
});

test('publisher links render in both email parts and Reddit behavior is unchanged', async () => {
  const article = 'https://publisher.example/stories/new-cafe';
  const news = await render(`[Read article](${article})`);
  assert.deepEqual(news.failures, []);
  assert.equal(news.outputs.send, 'true');
  const html = [...news.files.entries()].find(([file]) => file.endsWith('body.html'))[1];
  assert.ok(html.includes(`href="${article}"`));
  const text = [...news.files.entries()].find(([file]) => file.endsWith('body.txt'))[1];
  assert.equal(text, `[Read article](${article})`);
  const reddit = await render('https://news.google.com/read/article_one', { news: false });
  assert.deepEqual(reddit.failures, []);
  assert.equal(reddit.outputs.send, 'true');
});

test('Reddit Google Alerts feeds include Title Case titles and expected scopes', () => {
  const { api } = redditApi();
  assert.equal(api.alertFeeds.length, 4);
  assert.deepEqual(Array.from(api.alertFeeds, (item) => [item.family, item.title, item.scope]), [
    ['brand-mentions', 'Charlotte Third Places Brand, Website, and App Mentions', 'sitewide'],
    ['third-places-study-social', 'Charlotte Third Places, Study Spots, Remote Work, and Social Leads', 'r/Charlotte'],
    ['coffee-tea-bakery-books', 'Charlotte Coffee, Cafes, Tea, Bakeries, and Bookstores', 'r/Charlotte'],
    ['hangouts-games-markets-openings', 'Charlotte Hangouts, Games, Markets, Patios, and Openings', 'r/Charlotte']
  ]);
  for (const item of api.alertFeeds) {
    assert.match(item.url, /^https:\/\/www\.google\.com\/alerts\/feeds\/07617352116188862934\/\d+$/);
  }
});

test('Reddit mention matching checks exact names, website hosts, app identities, and Google highlight tags', () => {
  const { api } = redditApi();
  for (const [value, type] of [
    ['Have you tried CHARLOTTE **THIRD PLACES**?', 'name'],
    ['&lt;b&gt;Charlotte&lt;/b&gt; &lt;b&gt;Third Places&lt;/b&gt; is helpful', 'name'],
    ['https://www.charlottethirdplaces.com/places/one?source=reddit', 'website'],
    ['https://www.&lt;b&gt;charlottethirdplaces&lt;/b&gt;.com/map', 'website'],
    ['www.charlottethirdplaces.com/collections/reading', 'website'],
    ['charlottethirdplaces.com.', 'website'],
    ['https://apps.apple.com/gb/app/third-places/id6762573563?platform=iphone', 'ios-app'],
    ['https://play.google.com/store/apps/details?hl=en&amp;id=com.charlottethirdplaces.app', 'android-app']
  ]) {
    assert.deepEqual(Array.from(api.findBrandMentions(value), (match) => match.type), [type], value);
  }
  for (const value of [
    'https://notcharlottethirdplaces.com/',
    'https://charlottethirdplaces.com.other.example/story',
    'charlottethirdplaces.com.other.example',
    'https://apps.apple.com/us/app/other/id67625735630',
    'https://play.google.com/store/apps/details?id=com.charlottethirdplaces.app.debug',
    'https://other.example/store/apps/details?id=com.charlottethirdplaces.app'
  ]) {
    assert.equal(api.findBrandMentions(value).length, 0, value);
  }
});

test('Reddit collects Google Alerts brand mentions across Reddit ahead of r/Charlotte leads and unwraps Google links', async () => {
  const published = new Date(Date.now() - 2 * 86400000).toISOString();
  const alertUrl = (target) => `https://www.google.com/url?rct=j&amp;sa=t&amp;url=${encodeURIComponent(target)}&amp;ct=ga`;
  const entry = (id, target, title, content, date = published) => (
    `<entry><id>tag:google.com,2013:googlealerts/feed:${id}</id><title type="html">${title}</title>`
    + `<link href="${alertUrl(target)}"/><published>${date}</published><updated>${date}</updated>`
    + `<content type="html">${content}</content></entry>`
  );
  const atom = (entries) => `<?xml version="1.0" encoding="utf-8"?><feed xmlns="http://www.w3.org/2005/Atom">${entries.join('')}</feed>`;

  const leads = Array.from({ length: 205 }, (_value, index) => entry(
    `lead-${index}`,
    `https://old.reddit.com/r/Charlotte/comments/lead${index}/coffee_post/?utm_source=share&rdt=123`,
    `Best &lt;b&gt;coffee&lt;/b&gt; post ${index}`,
    'Looking for a good latte in South End.'
  ));

  const { api, disk, requests } = redditApi((url) => {
    if (url.pathname.endsWith('/12395306333397871062')) {
      return response(atom([
        entry('m0', 'https://www.reddit.com/r/webdev/comments/mention0/example/', 'Useful resource', '&lt;a href=&quot;https://www.charlottethirdplaces.com/places/one&quot;&gt;site&lt;/a&gt;'),
        entry('m1', 'https://www.reddit.com/r/NorthCarolina/comments/mention1/example/c1/', 'Try this app', 'https://apps.apple.com/us/app/third-places/id6762573563'),
        entry('m2', 'https://www.reddit.com/r/Charlotte/comments/mention2/comment/c2/', 'An Android option', 'https://play.google.com/store/apps/details?id=com.charlottethirdplaces.app'),
        entry('m3', 'https://www.reddit.com/r/Charlotte/comments/mention3/example/', '&lt;b&gt;Charlotte Third Places&lt;/b&gt; feedback', 'The latest change did not work for me.'),
        entry('translated', 'https://www.reddit.com/r/Charlotte/comments/mention4/example/?tl=es', 'Charlotte Third Places', 'charlottethirdplaces.com')
      ]));
    }
    if (url.pathname.endsWith('/12112252226718873439')) {
      return response(atom([
        ...leads,
        entry('wrong-sub', 'https://www.reddit.com/r/Raleigh/comments/ral1/coffee/', 'Raleigh coffee', 'Best coffee in Raleigh'),
        entry('thanks', 'https://www.reddit.com/r/Charlotte/comments/brandthread/example/thanks/', 'Charlotte Third Places', 'Thank you!')
      ]));
    }
    return response(atom([]));
  });

  await api.main();
  const output = JSON.parse(disk.files.get('/tmp/gh-aw/agent/reddit-candidates.json'));
  assert.equal(output.error, undefined);
  assert.equal(requests.length, 4);
  assert.equal(api.log.feeds_succeeded, 4);
  assert.equal(api.log.feeds_failed, 0);
  assert.equal(output.candidates.length, 200);
  assert.equal(output.candidates.slice(0, 4).every((item) => item.mention_matches.length > 0), true);
  assert.deepEqual(output.candidates.slice(0, 4).map((item) => item.permalink).sort(), [
    'https://www.reddit.com/r/Charlotte/comments/mention2/comment/c2/',
    'https://www.reddit.com/r/Charlotte/comments/mention3/example/',
    'https://www.reddit.com/r/NorthCarolina/comments/mention1/example/c1/',
    'https://www.reddit.com/r/webdev/comments/mention0/example/'
  ]);
  assert.equal(output.candidates.find((item) => item.post_id === 'mention0').outbound_url, 'https://www.charlottethirdplaces.com/places/one');
  assert.equal(output.candidates.some((item) => item.permalink.includes('Raleigh')), false);
  assert.equal(output.candidates.some((item) => item.post_id === 'mention4'), false);
  const thanksComment = output.candidates.find((item) => item.comment_id === 'thanks');
  assert.ok(thanksComment);
  assert.equal(thanksComment.mention_matches.length, 0);
});

test('Reddit mentions deduplicate by item identity and allow later mention comments on seen threads', () => {
  const { api } = redditApi();
  const brandFeed = api.alertFeeds[0];
  const coffeeFeed = api.alertFeeds[2];
  const published = new Date().toISOString();
  const makeXml = (id, url, title, content) => (
    `<entry><id>${id}</id><title type="html">${title}</title><link href="${url}"/>`
    + `<published>${published}</published><content type="html">${content}</content></entry>`
  );

  const first = api.parseAlertEntry(makeXml('id-1', 'https://www.reddit.com/r/Charlotte/comments/p1/example/', 'Useful resource', 'https://charlottethirdplaces.com/'), brandFeed);
  const second = api.parseAlertEntry(makeXml('id-2', 'https://www.reddit.com/r/Charlotte/comments/p2/example/', 'Useful resource', 'https://charlottethirdplaces.com/'), brandFeed);
  assert.equal(api.isSeen(second, [first]), false);
  assert.equal(api.isSeen(first, [first]), true);

  const ordinaryOne = api.parseAlertEntry(makeXml('id-3', 'https://www.reddit.com/r/Charlotte/comments/p3/example/', 'Coffee question', 'Ordinary text'), coffeeFeed);
  const ordinaryTwo = api.parseAlertEntry(makeXml('id-4', 'https://www.reddit.com/r/Charlotte/comments/p4/example/', 'Coffee question', 'Ordinary text'), coffeeFeed);
  assert.equal(api.isSeen(ordinaryTwo, [ordinaryOne]), true);

  const laterMentionOnSeenThread = api.parseAlertEntry(
    makeXml('id-5', 'https://www.reddit.com/r/Charlotte/comments/p3/example/', 'Coffee question', 'Try charlottethirdplaces.com!'),
    brandFeed
  );
  assert.equal(api.isSeen(laterMentionOnSeenThread, [ordinaryOne]), false);
  assert.equal(api.isSeen(laterMentionOnSeenThread, [laterMentionOnSeenThread]), true);
});

test('Reddit mention emails keep the Google Play link', async () => {
  const url = 'https://play.google.com/store/apps/details?id=com.charlottethirdplaces.app';
  const result = await render(`[Android app](${url})`, { news: false });
  assert.deepEqual(result.failures, []);
  assert.equal(result.outputs.send, 'true');
  assert.ok([...result.files.values()].some((value) => value.includes(`href="${url}"`)));
});
