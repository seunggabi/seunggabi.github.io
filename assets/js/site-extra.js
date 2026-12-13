  (function () {
    document.addEventListener('DOMContentLoaded', function () {
      var help = null, opener = null;
      function typing(t) {
        return t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName));
      }
      function navLink(kind) {
        var links = document.querySelectorAll('.post-navigation a');
        var re = kind === 'newer' ? /newer|다음/i : /older|이전/i;
        for (var i = 0; i < links.length; i++) {
          var label = (links[i].getAttribute('aria-label') || '') + ' ' + (links[i].textContent || '');
          if (re.test(label)) return links[i];
        }
        return null;
      }
      function randomPost() {
        fetch('/posts.json').then(function (r) { return r.json(); }).then(function (list) {
          var seen = [];
          try { seen = JSON.parse(localStorage.getItem('read-marks') || '[]'); } catch (e) {}
          var here = location.pathname;
          var pool = list.filter(function (p) { return p.url !== here && seen.indexOf(p.url) < 0; });
          if (!pool.length) pool = list.filter(function (p) { return p.url !== here; });
          if (pool.length) location.href = pool[Math.floor(Math.random() * pool.length)].url;
        }).catch(function () {});
      }
      function build() {
        help = document.createElement('div');
        help.id = 'kbd-help';
        help.hidden = true;
        help.innerHTML = '<div class="kbd-box" role="dialog" aria-modal="true" aria-labelledby="kbd-title">' +
          '<h2 id="kbd-title">키보드 단축키</h2><dl>' +
          '<dt><kbd>/</kbd></dt><dd>검색</dd>' +
          '<dt><kbd>n</kbd></dt><dd>다음(최신) 글</dd>' +
          '<dt><kbd>p</kbd></dt><dd>이전(오래된) 글</dd>' +
          '<dt><kbd>r</kbd></dt><dd>안 읽은 글 랜덤 이동</dd>' +
          '<dt><kbd>t</kbd></dt><dd>맨 위로</dd>' +
          '<dt><kbd>w</kbd></dt><dd>넓게 보기 켜기/끄기</dd>' +
          '<dt><kbd>?</kbd></dt><dd>이 도움말</dd></dl>' +
          '<button type="button" class="btn btn-sm btn-primary">닫기</button></div>';
        help.addEventListener('click', function (e) { if (e.target === help || e.target.tagName === 'BUTTON') close(); });
        document.body.appendChild(help);
      }
      function open() {
        if (!help) build();
        opener = document.activeElement;
        help.hidden = false;
        help.querySelector('button').focus();
      }
      function close() {
        if (!help || help.hidden) return;
        help.hidden = true;
        if (opener && opener.focus) opener.focus();
      }
      document.addEventListener('click', function (e) {
        if (e.target.closest && e.target.closest('[data-random]')) randomPost();
      });
      document.addEventListener('keydown', function (e) {
        if (e.key === 'Escape') { close(); return; }
        if (e.ctrlKey || e.metaKey || e.altKey || typing(e.target)) return;
        if (help && !help.hidden) {
          if (e.key === 'Tab') e.preventDefault();
          return;
        }
        var go;
        switch (e.key) {
          case '/':
            var input = document.getElementById('search-input');
            var trigger = document.getElementById('search-trigger');
            if (input && input.offsetParent === null && trigger) trigger.click();
            if (input) { e.preventDefault(); input.focus(); }
            break;
          case 'n': go = navLink('newer'); break;
          case 'p': go = navLink('older'); break;
          case 'r': randomPost(); break;
          case 't': window.scrollTo({ top: 0, behavior: window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth' }); break;
          case 'w': if (window.toggleWide) window.toggleWide(); break;
          case '?': e.preventDefault(); open(); break;
        }
        if (go && go.href) location.href = go.href;
      });
    });
  })();
  (function () {
    var KEY = 'wide-view', root = document.documentElement;
    try { if (localStorage.getItem(KEY) === '1') root.classList.add('wide'); } catch (e) {}
    document.addEventListener('DOMContentLoaded', function () {
      var topbar = document.getElementById('topbar');
      if (!topbar) return;
      var btn = document.createElement('button');
      btn.type = 'button';
      btn.id = 'wide-toggle';
      btn.className = 'btn btn-link';
      function sync() {
        var on = root.classList.contains('wide');
        btn.setAttribute('aria-pressed', on ? 'true' : 'false');
        btn.setAttribute('aria-label', on ? '사이드바 보기' : '넓게 보기');
        btn.title = (on ? '사이드바 보기' : '넓게 보기') + ' (w)';
        btn.innerHTML = '<i class="fas fa-fw ' + (on ? 'fa-down-left-and-up-right-to-center' : 'fa-up-right-and-down-left-from-center') + '"></i>';
      }
      window.toggleWide = function () {
        var on = root.classList.toggle('wide');
        try { localStorage.setItem(KEY, on ? '1' : '0'); } catch (e) {}
        sync();
      };
      btn.addEventListener('click', window.toggleWide);
      sync();
      topbar.appendChild(btn);
    });
  })();
  document.addEventListener('DOMContentLoaded', function () {
    var anchor = document.querySelector('.post-navigation');
    if (!anchor) return;
    fetch('/posts.json').then(function (r) { return r.json(); }).then(function (all) {
      var here = location.pathname;
      var cur = all.filter(function (p) { return p.url === here; })[0];
      if (!cur || !cur.cat) return;
      var group = all.filter(function (p) { return p.cat === cur.cat; });
      if (group.length < 2) return;
      group.reverse();
      var seen = [];
      try { seen = JSON.parse(localStorage.getItem('read-marks') || '[]'); } catch (e) {}
      var idx = group.indexOf(cur);
      var box = document.createElement('nav');
      box.id = 'series-nav';
      box.setAttribute('aria-labelledby', 'series-nav-title');
      var h = document.createElement('h2');
      h.id = 'series-nav-title';
      h.textContent = cur.cat + ' 시리즈 (' + (idx + 1) + '/' + group.length + ')';
      var ol = document.createElement('ol');
      group.forEach(function (p) {
        var li = document.createElement('li');
        if (p === cur) {
          li.setAttribute('aria-current', 'page');
          li.textContent = p.title;
        } else {
          if (seen.indexOf(p.url) >= 0) li.className = 'is-read-item';
          var a = document.createElement('a');
          a.href = p.url;
          a.textContent = p.title;
          li.appendChild(a);
        }
        ol.appendChild(li);
      });
      box.appendChild(h);
      box.appendChild(ol);
      anchor.parentNode.insertBefore(box, anchor);
    }).catch(function () {});
  });
  document.addEventListener('DOMContentLoaded', function () {
    var art = document.querySelector('article .content') || document.querySelector('article');
    if (!art || !document.querySelector('.post-navigation')) return;
    var bar = document.createElement('div');
    bar.id = 'read-bar';
    bar.setAttribute('aria-hidden', 'true');
    document.body.appendChild(bar);
    var ticking = false;
    function update() {
      ticking = false;
      var r = art.getBoundingClientRect();
      var total = r.height - window.innerHeight * 0.5;
      var done = total > 0 ? Math.min(1, Math.max(0, -r.top / total)) : 1;
      bar.style.transform = 'scaleX(' + done + ')';
    }
    function req() { if (!ticking) { ticking = true; requestAnimationFrame(update); } }
    window.addEventListener('scroll', req, { passive: true });
    window.addEventListener('resize', req);
    update();
  });
  document.addEventListener('DOMContentLoaded', function () {
    var KEY = 'recent-posts', MAX = 5;
    var list = [];
    try { list = JSON.parse(localStorage.getItem(KEY) || '[]'); } catch (e) { list = []; }
    if (!Array.isArray(list)) list = [];
    var here = location.pathname;
    var isPost = !!document.querySelector('.post-navigation');
    if (isPost) {
      var h1 = document.querySelector('article h1, h1[data-toc-skip]');
      var title = h1 ? h1.textContent.trim() : '';
      if (title) {
        list = list.filter(function (p) { return p && p.url !== here; });
        list.unshift({ url: here, title: title });
        list = list.slice(0, MAX + 1);
        try { localStorage.setItem(KEY, JSON.stringify(list)); } catch (e) {}
      }
    }
    var panel = document.querySelector('#panel-wrapper .access');
    var shown = list.filter(function (p) { return p && typeof p.url === 'string' && p.url.charAt(0) === '/' && p.url !== here; }).slice(0, MAX);
    if (!panel || !shown.length) return;
    var sec = document.createElement('section');
    sec.id = 'access-recent';
    var h = document.createElement('h2');
    h.className = 'panel-heading';
    h.textContent = '최근 본 글';
    var ul = document.createElement('ul');
    ul.className = 'content list-unstyled ps-0 pb-1 ms-1 mt-2';
    shown.forEach(function (p) {
      var li = document.createElement('li');
      li.className = 'text-truncate lh-lg';
      var a = document.createElement('a');
      a.href = p.url;
      a.textContent = p.title;
      li.appendChild(a);
      ul.appendChild(li);
    });
    sec.appendChild(h);
    sec.appendChild(ul);
    panel.appendChild(sec);
  });
  document.addEventListener('DOMContentLoaded', function () {
    document.querySelectorAll('.content a[href]').forEach(function (a) {
      var href = a.getAttribute('href');
      if (href.charAt(0) === '#' || a.classList.contains('popup') || a.target) return;
      a.target = '_blank';
      a.rel = 'noopener';
    });
  });
