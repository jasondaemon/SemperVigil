(() => {
  const rail = document.querySelector('main[data-front-page] .headline-rail');
  let activeAudio;

  async function loadPlayer() {
    const response = await fetch('/podcast/front-player.html');
    if (!response.ok) return;
    const fragment = document.createElement('template');
    fragment.innerHTML = await response.text();
    const player = fragment.content.querySelector('.front-podcast');
    if (!player || !rail.isConnected) return;
    rail.prepend(player);
    initPlayer(player);
  }

  function initPlayer(player) {
    const trigger = player.querySelector('[data-podcast-play]');
    const audio = player.querySelector('[data-podcast-audio]');
    const transport = player.querySelector('[data-podcast-transport]');
    const seek = player.querySelector('[data-podcast-seek]');
    const time = player.querySelector('[data-podcast-time]');
    if (!trigger || !audio || !transport || !seek || !time || player.hasAttribute('data-podcast-ready')) return;
    player.setAttribute('data-podcast-ready', '');
    const clock = (value) => {
      const seconds = Math.floor(value);
      return `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`;
    };
    audio.addEventListener('loadedmetadata', () => {
      if (!Number.isFinite(audio.duration)) return;
      seek.max = Math.ceil(audio.duration);
      seek.disabled = false;
    });
    const updateTime = () => {
      seek.value = Math.floor(audio.currentTime);
      seek.setAttribute('aria-valuetext', `${clock(audio.currentTime)} of ${clock(Number(seek.max))}`);
      time.textContent = `${clock(audio.currentTime)} / ${clock(Number(seek.max))}`;
    };
    for (const event of ['loadedmetadata', 'timeupdate', 'ended']) {
      audio.addEventListener(event, updateTime);
    }
    seek.addEventListener('input', () => {
      audio.currentTime = Math.min(Number(seek.value), audio.duration);
    });
    trigger.setAttribute('role', 'button');
    trigger.addEventListener('keydown', (event) => {
      if (event.key !== ' ') return;
      event.preventDefault();
      trigger.click();
    });
    trigger.addEventListener('click', (event) => {
      if (event.button !== 0 || event.metaKey || event.ctrlKey || event.shiftKey || event.altKey) return;
      event.preventDefault();
      if (!audio.paused) {
        audio.pause();
        return;
      }
      if (activeAudio !== audio) activeAudio?.pause();
      activeAudio = audio;
      audio.play().then(() => { transport.hidden = false; }).catch((error) => {
        if (error.name === 'AbortError') return;
        window.location.assign(trigger.href);
      });
    });
    const label = trigger.getAttribute('aria-label');
    function update() {
      const playing = !audio.paused && !audio.ended;
      trigger.firstElementChild.textContent = playing ? 'Ⅱ' : '▶';
      trigger.setAttribute('aria-label', playing ? label.replace('Play ', 'Pause ') : label);
    }
    for (const event of ['play', 'pause', 'ended']) audio.addEventListener(event, update);
  }

  document.querySelectorAll('.front-podcast').forEach(initPlayer);
  if (window.location.pathname === '/' && !window.location.search && rail) {
    loadPlayer().catch(() => {});
  }
})();
