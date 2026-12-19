// Small monochrome SVG icons used in place of emoji (emoji render differently
// on every OS and clash with the dark theme). Icons inherit the text colour.
(function () {
    const svg = (body, extra) => `<svg class="ico" viewBox="0 0 24 24" width="1.05em" height="1.05em" aria-hidden="true" style="vertical-align:-0.17em;flex:none;${extra || ''}" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">${body}</svg>`;
    const dot = c => `<span aria-hidden="true" style="display:inline-block;width:0.7em;height:0.7em;border-radius:50%;background:${c};vertical-align:0.02em;box-shadow:0 0 6px ${c};"></span>`;
    window.ICO = {
        bolt: svg('<path d="M13 2 4 14h7l-1 8 9-12h-7z" fill="currentColor" stroke="none"/>'),
        sun: svg('<circle cx="12" cy="12" r="4.2"/><path d="M12 2v2.5M12 19.5V22M2 12h2.5M19.5 12H22M4.9 4.9l1.8 1.8M17.3 17.3l1.8 1.8M4.9 19.1l1.8-1.8M17.3 6.7l1.8-1.8"/>'),
        wind: svg('<path d="M3 8h11a3 3 0 1 0-3-3M3 12h16a3 3 0 1 1-3 3M3 16h8"/>'),
        target: svg('<circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="5"/><circle cx="12" cy="12" r="1.5" fill="currentColor"/>'),
        warn: svg('<path d="M12 3 2 20h20z"/><path d="M12 10v4M12 17h.01"/>'),
        bull: dot('#4caf50'), bear: dot('#f44336'), neutral: dot('#9e9e9e'),
    };
})();
