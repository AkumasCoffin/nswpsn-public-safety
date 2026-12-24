/*
 * Christmas Eve popup linking to Lights Down Under, our Christmas lights site.
 *
 * Shows on 24 December 2026 only and removes itself at midnight on the
 * visitor's own clock, so every state gets it until its own midnight. A corner
 * card, not a modal: it never covers or blocks the page behind it. Closing it
 * keeps it closed on every page.
 *
 * Self-contained. After Christmas, delete this file and its script tags.
 */
(function () {
  if (window.__lduPopupLoaded) return;
  window.__lduPopupLoaded = true;

  var KEY = 'ldu-popup-2026';
  var START = new Date(2026, 11, 24).getTime();
  var END = new Date(2026, 11, 25).getTime();

  function live() { var n = Date.now(); return n >= START && n < END; }
  if (!live() || window.self !== window.top) return;
  try { if (localStorage.getItem(KEY)) return; } catch (e) {}

  var CSS =
    '.ldu-pop{position:fixed;right:1rem;bottom:1rem;z-index:9000;box-sizing:border-box;' +
    'width:min(340px,calc(100vw - 2rem));padding:1.1rem 1.15rem 1.15rem;' +
    'background:#1e293b;color:#fff;border:1px solid rgba(148,163,184,.22);border-radius:14px;' +
    'box-shadow:0 25px 60px -12px rgba(0,0,0,.75);' +
    'font-family:"Space Grotesk",-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif}' +
    '.ldu-pop h2{margin:0 2rem .35rem 0;font-size:1.05rem;font-weight:700;line-height:1.3;color:#fff}' +
    '.ldu-pop p{margin:0 0 .95rem;font-size:.88rem;line-height:1.5;color:#cbd5e1}' +
    '.ldu-pop-links{display:flex;gap:.6rem}' +
    '.ldu-pop-links a{flex:1;padding:.65rem .5rem;border-radius:8px;border:1px solid transparent;' +
    'text-align:center;text-decoration:none;font-weight:700;font-size:.85rem;white-space:nowrap}' +
    '.ldu-pop-links a:hover{filter:brightness(1.08)}' +
    '.ldu-pop-santa{background:#f97316;color:#fff}' +
    '.ldu-pop .ldu-pop-lights{background:rgba(255,255,255,.08);color:#e2e8f0;border-color:rgba(148,163,184,.22)}' +
    '.ldu-pop-x{position:absolute;top:.35rem;right:.35rem;width:40px;height:40px;padding:0;border:0;' +
    'border-radius:8px;background:none;color:#cbd5e1;font:400 1.5rem/1 sans-serif;cursor:pointer}' +
    '.ldu-pop-x:hover{background:rgba(255,255,255,.08);color:#fff}' +
    '.ldu-pop a:focus-visible,.ldu-pop button:focus-visible{outline:2px solid #fff;outline-offset:2px}';

  function show() {
    if (!live()) return;
    var style = document.createElement('style');
    style.textContent = CSS;
    document.head.appendChild(style);

    var box = document.createElement('section');
    box.className = 'ldu-pop';
    box.setAttribute('aria-label', 'Christmas Eve on Lights Down Under');
    box.innerHTML =
      '<button type="button" class="ldu-pop-x" aria-label="Close">&times;</button>' +
      '<h2>Santa is on his way</h2>' +
      '<p>Track him live tonight, or find Christmas lights near you, on our other site, Lights Down Under.</p>' +
      '<div class="ldu-pop-links">' +
      '<a class="ldu-pop-santa" href="https://ldu.forcequit.xyz/santa" target="_blank" rel="noopener">Track Santa</a>' +
      '<a class="ldu-pop-lights" href="https://ldu.forcequit.xyz/" target="_blank" rel="noopener">Find lights</a>' +
      '</div>';
    document.body.appendChild(box);

    var timer;
    function remove() {
      clearInterval(timer);
      box.remove();
    }
    box.querySelector('.ldu-pop-x').addEventListener('click', function () {
      try { localStorage.setItem(KEY, '1'); } catch (e) {}
      remove();
    });
    // Checked on a tick rather than one long timeout, which a sleeping phone
    // or laptop would fire late.
    timer = setInterval(function () { if (!live()) remove(); }, 15000);
  }

  if (document.body) show();
  else document.addEventListener('DOMContentLoaded', show);
})();
