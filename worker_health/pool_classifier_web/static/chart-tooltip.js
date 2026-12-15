let tooltip;
let announcement;
let active;
let leaveTimer;

function addText(parent, tag, className, text) {
    const element = document.createElement(tag);
    element.className = className;
    element.textContent = text;
    parent.append(element);
    return element;
}

function initialize() {
    if (tooltip) return;
    tooltip = addText(document.body, "div", "chart-tooltip", "");
    tooltip.id = "chart-inspection-tooltip";
    tooltip.hidden = true;
    tooltip.setAttribute("role", "tooltip");
    announcement = addText(document.body, "div", "chart-tooltip-announcement", "");
    announcement.setAttribute("role", "status");
    announcement.setAttribute("aria-atomic", "true");
    tooltip.addEventListener("pointerenter", () => clearTimeout(leaveTimer));
    tooltip.addEventListener("pointerleave", () => leaveChartTooltip(active?.owner));
    document.addEventListener("keydown", event => {
        if (event.key === "Escape") hideChartTooltip();
    });
    document.addEventListener("pointerdown", event => {
        if (active && !active.owner.contains(event.target) && !tooltip.contains(event.target)) hideChartTooltip();
    }, true);
    document.addEventListener("scroll", event => {
        if (!tooltip.contains(event.target)) hideChartTooltip();
    }, true);
    window.addEventListener("resize", () => hideChartTooltip());
}

export function hideChartTooltip(owner) {
    if (!active || (owner && owner !== active.owner)) return;
    clearTimeout(leaveTimer);
    const dismissed = active;
    active = undefined;
    tooltip.hidden = true;
    announcement.textContent = "";
    dismissed.onHide?.();
}

export function leaveChartTooltip(owner) {
    if (!active || owner !== active.owner) return;
    clearTimeout(leaveTimer);
    leaveTimer = setTimeout(() => hideChartTooltip(owner), 150);
}

function placeAxis(min, max, size, preferred, alternate) {
    const farEdge = max - size;
    if (preferred >= min && preferred <= farEdge) return preferred;
    if (alternate >= min && alternate <= farEdge) return alternate;
    return Math.max(min, Math.min(preferred, farEdge));
}

function positionTooltip(anchor, point) {
    const { width, height } = tooltip.getBoundingClientRect();
    const mark = anchor.getBoundingClientRect();
    const edge = 8;
    const gap = 12;
    const right = (point?.clientX ?? mark.right) + gap;
    const left = (point?.clientX ?? mark.left) - gap - width;
    const above = (point?.clientY ?? mark.top) - gap - height;
    const below = (point?.clientY ?? mark.bottom) + gap;
    const x = placeAxis(edge, window.innerWidth - edge, width, right, left);
    const y = placeAxis(edge, window.innerHeight - edge, height, above, below);
    tooltip.style.left = `${x}px`;
    tooltip.style.top = `${y}px`;
}

export function showChartTooltip(owner, { heading, rows, note, point, anchor = owner, key, announce = false, onHide }) {
    initialize();
    clearTimeout(leaveTimer);
    if (active?.owner !== owner) hideChartTooltip();
    const changed = !active || active.key !== key;
    if (changed) {
        tooltip.replaceChildren();
        addText(tooltip, "p", "chart-tooltip-heading", heading);
        const list = addText(tooltip, "dl", "chart-tooltip-rows", "");
        for (const { label, value, current = false } of rows) {
            const row = addText(list, "div", current ? "chart-tooltip-row active" : "chart-tooltip-row", "");
            addText(row, "dt", "", label);
            addText(row, "dd", "", value);
        }
        if (note) addText(tooltip, "p", "chart-tooltip-note", note);
    }
    active = { owner, key, onHide };
    tooltip.hidden = false;
    if (announce) {
        announcement.textContent = [heading, ...rows.map(({ label, value }) => `${label}: ${value}`), note]
            .filter(Boolean).join(". ");
    }
    if (changed) positionTooltip(anchor, point);
}

export function bindChartMark(mark, details) {
    const show = announce => {
        const { onShow, ...content } = details();
        showChartTooltip(mark, { ...content, announce });
        onShow?.();
    };
    mark.removeAttribute("title");
    mark.addEventListener("pointermove", event => { if (event.pointerType !== "touch") show(false); });
    mark.addEventListener("pointerup", event => { if (event.pointerType === "touch") show(true); });
    mark.addEventListener("pointerleave", event => {
        if (event.pointerType !== "touch") leaveChartTooltip(mark);
    });
    mark.addEventListener("focus", () => { if (mark.matches(":focus-visible")) show(true); });
    mark.addEventListener("blur", () => hideChartTooltip(mark));
}

initialize();
