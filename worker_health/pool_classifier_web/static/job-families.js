(() => {
    const section = document.getElementById("job-families");
    if (!section) return;

    // Stored pool pages can still contain the previous table markup.
    const mount = section.querySelector("[data-suite-explorer], table");
    const explorer = document.createElement("div");
    explorer.className = "job-suite-explorer";
    explorer.hidden = true;
    explorer.innerHTML = `
        <div>
            <div class="job-suite-list-heading"><span>Suite</span><span>Share of time</span></div>
            <ul class="job-suite-list" aria-label="Suites by share of worker time"></ul>
        </div>
        <section id="job-suite-detail" class="job-suite-detail" aria-labelledby="job-suite-name">
            <div aria-live="polite">
                <h3 id="job-suite-name"></h3>
                <p class="gen"></p>
            </div>
            <table class="not-sortable" aria-label="Jobs in selected suite">
                <thead><tr><th scope="col">Job name</th><th scope="col">Runs</th><th scope="col">Worker-hours</th></tr></thead>
                <tbody></tbody>
            </table>
            <a class="job-suite-all" hidden></a>
        </section>`;
    mount.replaceWith(explorer);
    const trendMount = document.createElement("div");
    trendMount.hidden = true;
    explorer.before(trendMount);
    const stylesheet = document.createElement("link");
    stylesheet.rel = "stylesheet";
    stylesheet.href = "/static/job-families.css?v=4";
    document.head.append(stylesheet);

    const status = section.querySelector('[role="status"]');
    const oldButtons = [...section.querySelectorAll("button[data-days]")];
    if (oldButtons.length) {
        for (const button of oldButtons) {
            button.dataset.range = { 1: "24h", 3: "3d", 7: "7d" }[button.dataset.days];
        }
        const shortButtons = ["3h", "12h"].map(range => {
            const button = document.createElement("button");
            button.type = "button";
            button.dataset.range = range;
            button.textContent = `[${range}]`;
            return button;
        });
        oldButtons[0].before(...shortButtons);
    }
    const periodButtons = [...section.querySelectorAll("button[data-range]")];
    const suiteList = explorer.querySelector(".job-suite-list");
    const detailHeading = explorer.querySelector("#job-suite-name");
    const detailSummary = explorer.querySelector(".job-suite-detail p");
    const jobRows = explorer.querySelector("tbody");
    const detailLink = explorer.querySelector(".job-suite-all");
    const detailPath = section.dataset.endpoint.replace(/^\/api\/v1/, "").replace(/\/job-families$/, "/jobs-by-suite");
    const previewLimit = 5;
    const number = new Intl.NumberFormat();
    const percent = new Intl.NumberFormat(undefined, { style: "percent", maximumFractionDigits: 1 });
    const decimal = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
    const hours = seconds => decimal.format(seconds / 3600);
    const runsLabel = runs => `${number.format(runs)} ${runs === 1 ? "run" : "runs"}`;
    const params = new URLSearchParams(window.location.search);
    let selectedName = params.get("jobs_suite");
    let activeButton;
    let request;
    const trendReady = import("/static/job-family-trend.js")
        .then(module => module.createJobFamilyTrend(trendMount))
        .catch(() => null);

    function select(family, button, chart, range) {
        activeButton?.setAttribute("aria-pressed", "false");
        button.setAttribute("aria-pressed", "true");
        activeButton = button;
        selectedName = family.name;
        chart?.select(family.name);
        detailHeading.textContent = family.name;
        detailSummary.textContent = `${runsLabel(family.runs)} · ${hours(family.seconds)} worker-hours`;
        jobRows.replaceChildren();
        const preview = [...family.jobs].sort((a, b) => b.worker_seconds - a.worker_seconds || b.runs - a.runs
            || (a.task_name ?? "").localeCompare(b.task_name ?? ""));
        for (const job of preview.slice(0, previewLimit)) {
            const row = jobRows.insertRow();
            row.insertCell().textContent = job.task_name ?? "Unknown job name";
            row.insertCell().textContent = number.format(job.runs);
            row.insertCell().textContent = hours(job.worker_seconds);
        }
        detailLink.href = `${detailPath}?${new URLSearchParams({ range, suite: family.name })}`;
        detailLink.textContent = preview.length > previewLimit
            ? `View all ${number.format(preview.length)} jobs →`
            : "Open Jobs by Suite →";
        detailLink.hidden = false;
    }

    function render(data, chart, range) {
        const families = new Map();
        let runs = 0;
        let seconds = 0;
        for (const job of data.jobs) {
            if (!families.has(job.job_family)) {
                families.set(job.job_family, { name: job.job_family, runs: 0, seconds: 0, jobs: [] });
            }
            const family = families.get(job.job_family);
            family.runs += job.runs;
            family.seconds += job.worker_seconds;
            family.jobs.push(job);
            runs += job.runs;
            seconds += job.worker_seconds;
        }

        if (!runs) {
            status.textContent = "No observed finished runs with execution time in this period.";
            return;
        }

        const ordered = [...families.values()].sort((a, b) => b.seconds - a.seconds || a.name.localeCompare(b.name));
        const initial = families.get(selectedName) ?? ordered[0];
        if (chart && data.trend) {
            trendMount.hidden = false;
            chart.render(data.trend, ordered.map(family => family.name), initial.name);
        }
        suiteList.replaceChildren();
        activeButton = undefined;
        for (const family of ordered) {
            const item = document.createElement("li");
            const button = document.createElement("button");
            button.type = "button";
            button.setAttribute("aria-pressed", "false");
            button.setAttribute("aria-controls", "job-suite-detail");
            const name = document.createElement("span");
            const share = document.createElement("span");
            name.textContent = family.name;
            share.textContent = seconds > 0 ? percent.format(family.seconds / seconds) : "—";
            button.append(name, share);
            button.addEventListener("click", () => select(family, button, chart, range));
            item.append(button);
            suiteList.append(item);
            if (initial === family) select(family, button, null, range);
        }
        status.textContent = `Observed finished runs · ${runsLabel(runs)} · ${hours(seconds)} worker-hours in this period`;
        explorer.hidden = false;
    }

    async function load(selected) {
        request?.abort();
        request = new AbortController();
        const { signal } = request;
        for (const button of periodButtons) {
            button.classList.toggle("active", button === selected);
            button.setAttribute("aria-pressed", String(button === selected));
        }
        status.textContent = "Loading jobs by suite…";
        explorer.hidden = true;
        trendMount.hidden = true;
        try {
            const response = await fetch(`${section.dataset.endpoint}?range=${selected.dataset.range}`, { signal });
            if (!response.ok) throw new Error(`HTTP ${response.status}`);
            const data = await response.json();
            const chart = await trendReady;
            if (!signal.aborted) render(data, chart, selected.dataset.range);
        } catch (error) {
            if (!signal.aborted) status.textContent = `Jobs by suite unavailable (${error.message}).`;
        }
    }

    for (const button of periodButtons) button.addEventListener("click", () => load(button));
    load(periodButtons.find(button => button.dataset.range === params.get("jobs_range"))
        ?? periodButtons.find(button => button.dataset.range === "24h"));
})();
