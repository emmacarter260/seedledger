'use strict';

/*
 * Seedledger pages.
 *
 * A small read-only view of the group's ledger: sections, lists
 * and notes. Edits arrive through the sync channel from the
 * group's devices; browsing here is public.
 */

const SECTIONS = [
  {
    "name": "Bed one, roots",
    "note": "Carrots and parsnips under fleece",
    "items": [
      {
        "title": "Carrots, early Nantes",
        "detail": "Sown in drills, fleece pinned",
        "when": "Mar",
        "done": 9
      },
      {
        "title": "Parsnips, hollow crown",
        "detail": "Slow to show, keep the bed damp",
        "when": "Mar",
        "done": 6
      },
      {
        "title": "Beetroot, boltardy",
        "detail": "Thinned to a hand apart",
        "when": "Apr",
        "done": 8
      },
      {
        "title": "Spring onions",
        "detail": "Successional row every fortnight",
        "when": "Apr",
        "done": 11
      }
    ]
  },
  {
    "name": "Bed two, greens",
    "note": "Chard and kale through the winter",
    "items": [
      {
        "title": "Rainbow chard",
        "detail": "Cut-and-come-again, outer leaves",
        "when": "May",
        "done": 13
      },
      {
        "title": "Curly kale",
        "detail": "Netted against pigeons",
        "when": "May",
        "done": 10
      },
      {
        "title": "Spinach, perpetual",
        "detail": "Bolts in heat, sow in shade",
        "when": "Jun",
        "done": 7
      },
      {
        "title": "Lettuce, little gem",
        "detail": "Successional, twelve at a time",
        "when": "Jun",
        "done": 12
      }
    ]
  },
  {
    "name": "Tool shed",
    "note": "Shared tools and who has them",
    "items": [
      {
        "title": "Long-handled hoe",
        "detail": "Sharpened, back on the rack",
        "when": "Shed",
        "done": 5
      },
      {
        "title": "Watering cans, two",
        "detail": "Rose attachments in the tin",
        "when": "Shed",
        "done": 8
      },
      {
        "title": "Wheelbarrow",
        "detail": "Tyre pumped, handles oiled",
        "when": "Shed",
        "done": 4
      },
      {
        "title": "Seed tin",
        "detail": "Sorted by sowing month",
        "when": "Shed",
        "done": 14
      }
    ]
  },
  {
    "name": "Harvest notes",
    "note": "What came up, what the slugs took",
    "items": [
      {
        "title": "Broad beans, first picking",
        "detail": "A carrier bag full, more coming",
        "when": "Jul",
        "done": 12
      },
      {
        "title": "Courgettes",
        "detail": "Check daily or they turn to marrows",
        "when": "Aug",
        "done": 15
      },
      {
        "title": "Sweetcorn",
        "detail": "Cobs filling, netting on",
        "when": "Aug",
        "done": 9
      },
      {
        "title": "Pumpkins",
        "detail": "Two good ones for the show bench",
        "when": "Oct",
        "done": 6
      }
    ]
  }
];

const ROUTES = [
  {
    "name": "Bed one, roots",
    "rows": 16,
    "updated": "2026-12-08"
  },
  {
    "name": "Bed two, greens",
    "rows": 14,
    "updated": "2026-12-10"
  },
  {
    "name": "Tool shed",
    "rows": 9,
    "updated": "2026-12-05"
  },
  {
    "name": "Harvest notes",
    "rows": 18,
    "updated": "2026-11-29"
  }
];

function escapeHtml(text) {
  return String(text).replace(/[&<>"']/g, (c) => ({
    '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;',
  }[c]));
}

function totalItems() {
  return SECTIONS.reduce((sum, section) => sum + section.items.length, 0);
}

function homePage() {
  const sectionCards = SECTIONS.map((section) => {
    const rows = section.items.map((item) => (
      `<tr data-search="${escapeHtml((item.title + ' ' + item.detail).toLowerCase())}">` +
      `<td>${escapeHtml(item.title)}</td><td>${escapeHtml(item.detail)}</td>` +
      `<td>${escapeHtml(item.when)}</td><td class="num">${item.done}</td></tr>`
    )).join('\n');
    return `<section class="entry">
      <h2>${escapeHtml(section.name)}</h2>
      <p class="note">${escapeHtml(section.note)}</p>
      <table>
        <thead><tr><th>Entry</th><th>Detail</th><th>When</th><th class="num">Ticks</th></tr></thead>
        <tbody>${rows}</tbody>
      </table>
    </section>`;
  }).join('\n');

  const routeItems = ROUTES.map((route) => (
    `<li><span>${escapeHtml(route.name)}</span>` +
    `<span class="meta">${route.rows} cards \u00b7 updated ${escapeHtml(route.updated)}</span></li>`
  )).join('\n');

  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Seedledger — allotment garden records</title>
<link rel="icon" href="/favicon.svg" type="image/svg+xml">
<style>
  :root { color-scheme: light; }
  * { box-sizing: border-box; }
  body { margin: 0; font-family: Georgia, "Times New Roman", serif; color: #2b3128; background: #eef0ea; }
  header { background: #44512b; color: #f3efe0; padding: 26px 28px 22px; }
  header .row { max-width: 920px; margin: 0 auto; display: flex; align-items: baseline; gap: 14px; flex-wrap: wrap; }
  header h1 { margin: 0; font-size: 30px; font-weight: 600; letter-spacing: .01em; }
  header span { opacity: .85; font-style: italic; }
  main { max-width: 920px; margin: 28px auto 10px; padding: 0 20px; }
  .intro { line-height: 1.6; color: #4c584c; }
  .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 12px; margin: 18px 0 6px; }
  .stat { background: #fffdf4; border: 1px solid #c9d4cf; border-radius: 10px; padding: 14px 16px; }
  .stat .label { font-size: 12px; text-transform: uppercase; letter-spacing: .07em; color: #64756e; font-family: Helvetica, Arial, sans-serif; }
  .stat .value { font-size: 24px; margin-top: 4px; }
  .search { margin: 20px 0 4px; }
  .search input { width: 100%; padding: 11px 14px; border: 1px solid #c4cba8; border-radius: 8px; font-size: 15px; background: #fffdf4; color: #2b3128; }
  section.entry { background: #fffdf4; border: 1px solid #c9d4cf; border-radius: 10px; padding: 18px 20px 10px; margin-top: 16px; }
  section.entry h2 { margin: 0; font-size: 20px; }
  section.entry .note { margin: 4px 0 10px; color: #64756e; font-style: italic; }
  table { width: 100%; border-collapse: collapse; font-size: 15px; }
  th { text-align: left; font-family: Helvetica, Arial, sans-serif; font-size: 11px; text-transform: uppercase; letter-spacing: .06em; color: #64756e; padding: 6px 8px; border-bottom: 1px solid #c9d4cf; }
  td { padding: 8px; border-bottom: 1px solid #e8ead6; }
  tr:last-child td { border-bottom: none; }
  .num { text-align: right; }
  ul.routes { list-style: none; margin: 6px 0 10px; padding: 0; }
  ul.routes li { display: flex; justify-content: space-between; gap: 12px; padding: 8px 2px; border-bottom: 1px solid #e8ead6; }
  ul.routes li:last-child { border-bottom: none; }
  ul.routes .meta { color: #64756e; font-size: 13px; white-space: nowrap; }
  footer { text-align: center; color: #64756e; font-size: 13px; padding: 26px 0 36px; font-style: italic; }
</style>
</head>
<body>
<header><div class="row"><h1>Seedledger</h1><span>sowing dates and harvest notes for the allotment group</span></div></header>
<main>
  <p class="intro">A small public view of our allotment garden records: sowing dates, bed plans and harvest notes. Browsing is public; bed updates arrive from the group's devices through the sync channel.</p>
  <div class="stats">
    <div class="stat"><div class="label">Sections</div><div class="value">${SECTIONS.length}</div></div>
    <div class="stat"><div class="label">Entries listed</div><div class="value">${totalItems()}</div></div>
    <div class="stat"><div class="label">Lists</div><div class="value">${ROUTES.length}</div></div>
    <div class="stat"><div class="label">Sync</div><div class="value">live</div></div>
  </div>
  <div class="search"><input id="q" type="search" placeholder="Search the ledger..." aria-label="Search the ledger"></div>
  ${sectionCards}
  <section class="entry">
    <h2>Lists</h2>
    <p class="note">Kept in sync across the group's devices</p>
    <ul class="routes">${routeItems}</ul>
  </section>
</main>
<footer>Seedledger \u00b7 kept by the group \u00b7 status at /api/status</footer>
<script>
  var q = document.getElementById('q');
  q.addEventListener('input', function () {
    var needle = q.value.trim().toLowerCase();
    document.querySelectorAll('tr[data-search]').forEach(function (row) {
      row.style.display = !needle || row.dataset.search.indexOf(needle) >= 0 ? '' : 'none';
    });
  });
</script>
</body>
</html>`;
}

function routesJson() {
  return { routes: ROUTES };
}

function entriesJson() {
  return {
    sections: SECTIONS.map((section) => ({
      name: section.name,
      note: section.note,
      items: section.items.length,
    })),
  };
}

module.exports = { homePage, routesJson, entriesJson };
