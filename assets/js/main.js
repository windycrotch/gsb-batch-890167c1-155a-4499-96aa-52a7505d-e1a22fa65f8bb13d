/*
  Netiscope GUI frontend.

  The WebSocket protocol is session oriented: every frame is a JSON envelope
  ({type, session_id, seq, check, level, mnemonic, details, timestamp, ...}).
  A "session_start" frame marks the authoritative reset boundary for the
  current session; a "session_end" frame is the explicit terminal event.
  Messages from older sessions are ignored once a newer session starts, so
  rapid Start/Stop clicks can never mix two rounds of results.
*/

var checksList
var checkStatuses = {}
var severity = "warning"
var textfilter = ""
var allResults = []

// ---- session / connection state -------------------------------------------

var ws = null
var wsShouldRun = true
var wsRetryDelay = 500
var wsReconnectTimer = null

// sessionId is the session currently rendered. "__pending__" means a Start
// was clicked and we are waiting for the new session_start boundary; null
// means no session has been observed yet.
var sessionId = null
var pendingSession = false

// ---- incoming messages -----------------------------------------------------

// handleIncomingResult renders one finding that belongs to the active session.
function handleIncomingResult(data) {
	allResults.push(data)

	var checkName = String(data.check || "unknown").toLowerCase()

	// Lazily build the accordion entry for checks that were not part of the
	// optimistic Start rendering (this is what makes a reloaded tab show the
	// complete results of the session that is still running/finished).
	if ($("#table_" + checkName).length === 0) {
		ensureCheckAccordion(checkName)
	}

	// add to result table
	$("#table_" + checkName).append(formatResult(data))

	// update counters
	if (!checkStatuses["admin"]) {
		checkStatuses["admin"] = newCheckStatus()
	}
	checkStatuses["admin"][levelToName(data.level)] += 1
	updateCheckStatus("admin")

	if (!checkStatuses[checkName]) {
		checkStatuses[checkName] = newCheckStatus()
	}
	checkStatuses[checkName][levelToName(data.level)] += 1
	updateCheckStatus(checkName)

	// A legacy/compat terminal finding (admin FINISH) also restores buttons;
	// the authoritative handling is in handleSessionEnd.
	if (data.mnemonic && data.mnemonic.endsWith("FINISH") && checkName === "admin") {
		setRunningUI(false, "finished")
	}
}

// handleSessionStart adopts a new session and resets the view. The server
// replays the whole session log to a newly connected socket, so this reset is
// also what makes a reloaded/reconnected tab repopulate cleanly without
// duplicating rows.
function handleSessionStart(msg) {
	sessionId = msg.session_id
	pendingSession = false
	allResults = []
	checkStatuses = {}

	$("#results_accordion").empty()
	ensureCheckAccordion("admin")
	checkStatuses["admin"] = newCheckStatus()
	updateCheckStatus("admin")

	// Build accordion entries for the checks declared by the session.
	var names = (msg.checks || []).slice()
	names.forEach(function(name) {
		ensureCheckAccordion(name)
	})

	setRunningUI(true, "running")
	updateSessionBadge(msg, "running")
}

function handleSessionEnd(msg) {
	if (msg.session_id && sessionId && msg.session_id !== sessionId) {
		// Terminal event of a session we are no longer showing.
		return
	}
	if (msg.session_id) {
		sessionId = msg.session_id
	}
	pendingSession = false
	setRunningUI(false, msg.status || "completed")
	updateSessionBadge(msg, msg.status || "completed")

	// Stop all per-check spinners.
	$('[id$="_spinner"]').hide()
}

function handleWsMessage(event) {
	var msg
	try {
		msg = JSON.parse(event.data)
	} catch (e) {
		// Never let a single malformed frame kill the handler.
		return
	}
	if (!msg || typeof msg !== "object") {
		return
	}

	if (msg.type === "session_start") {
		handleSessionStart(msg)
		return
	}
	if (msg.type === "session_end") {
		handleSessionEnd(msg)
		// The end envelope also carries the admin FINISH finding; render it
		// (the server sends it as the same frame, not as a separate result).
		if (msg.mnemonic) {
			handleIncomingResult(msg)
		}
		return
	}

	// Ordinary result frame. Drop frames belonging to a superseded session
	// while a new session boundary is pending or a newer session is active.
	if (msg.session_id) {
		if (pendingSession || (sessionId && msg.session_id !== sessionId)) {
			return
		}
	}
	if (msg.mnemonic) {
		handleIncomingResult(msg)
	}
}

// ---- WebSocket lifecycle ---------------------------------------------------

function wsUrl() {
	var scheme = window.location.protocol === "https:" ? "wss:" : "ws:"
	return scheme + "//" + window.location.host + "/api/results/"
}

function connectWebSocket() {
	if (!wsShouldRun) {
		return
	}
	setConnectionBadge("connecting")
	try {
		ws = new WebSocket(wsUrl())
	} catch (e) {
		scheduleReconnect()
		return
	}

	ws.onopen = function() {
		wsRetryDelay = 500
		setConnectionBadge("connected")
	}
	ws.onmessage = handleWsMessage
	ws.onclose = function() {
		setConnectionBadge("disconnected")
		if (wsShouldRun) {
			scheduleReconnect()
		}
	}
	ws.onerror = function() {
		// The following onclose handles reconnect.
		try { ws.close() } catch (e) {}
	}
}

function scheduleReconnect() {
	if (wsReconnectTimer !== null) {
		return
	}
	wsReconnectTimer = setTimeout(function() {
		wsReconnectTimer = null
		wsRetryDelay = Math.min(wsRetryDelay * 2, 5000)
		connectWebSocket()
	}, wsRetryDelay)
}

// ---- UI state --------------------------------------------------------------

function setRunningUI(running, status) {
	if (running) {
		$("#startbutton").html(`<span>Running</span> <span class="spinner-border spinner-border-sm"></span>`)
		$("#startbutton").prop("disabled", true)
		$("#stopbutton").prop("disabled", false)
		$("#stopbutton").html(`Stop`)
	} else {
		$("#startbutton").html(`Start`)
		$("#startbutton").prop("disabled", false)
		$("#stopbutton").prop("disabled", true)
		$("#stopbutton").html(`Stop`)
	}
}

function setConnectionBadge(state) {
	var el = $("#ws_connection")
	if (el.length === 0) {
		return
	}
	var map = {
		connected: [" Connected ", "success"],
		connecting: [" Connecting… ", "warning"],
		disconnected: [" Disconnected (retrying…) ", "danger"],
	}
	var entry = map[state] || map.disconnected
	el.removeClass("text-bg-success text-bg-warning text-bg-danger")
		.addClass("text-bg-" + entry[1])
		.text(entry[0])
}

function updateSessionBadge(msg, status) {
	var el = $("#session_status")
	if (el.length === 0) {
		return
	}
	var labels = {
		running: "Running " + (msg.session_id || ""),
		completed: "Completed " + (msg.session_id || ""),
		stopped: "Stopped " + (msg.session_id || ""),
		failed: "Failed " + (msg.session_id || "")
	}
	el.removeClass("text-bg-primary text-bg-success text-bg-danger text-bg-secondary")
	if (status === "running") {
		el.addClass("text-bg-primary")
	} else if (status === "completed") {
		el.addClass("text-bg-success")
	} else if (status === "stopped") {
		el.addClass("text-bg-secondary")
	} else {
		el.addClass("text-bg-danger")
	}
	el.text(labels[status] || status)
}

// ---- initialization --------------------------------------------------------

// initialization
$.when($.ready).then(function() {
	// show current software version, because why not?
	$.ajax({
		url: '/api/version',
		success: function(data) {
			$("#version").text(data.params)
		},
	})

	// retrieve list of potential checks
	$.ajax({
		url: '/api/control/checks',
		success: function(data) {
			checksList = data.params
			showChecksList()
		},
	})

	// reflect the state of the latest session (e.g. after reopening a tab)
	$.ajax({
		url: '/api/control/status',
		success: function(data) {
			var info = data.params
			if (info && info.status && info.status !== "running") {
				updateSessionBadge({session_id: info.session_id}, info.status)
				setRunningUI(false, info.status)
			} else if (info && info.status === "running") {
				setRunningUI(true, "running")
				updateSessionBadge({session_id: info.session_id}, "running")
			}
		},
	})

	// prepare receiving results via WebSocket (session stream + replay)
	connectWebSocket()

	// handlers for buttons and input field changes
	$("#severity_filter").on('change', filterChanged)
	$("#textfilter").on("input", filterChanged)
	$("#startbutton").on("click", startChecks)
	$("#stopbutton").on("click", stopChecks)
	$("#downloadbutton").on("click", downloadResultsAsJSONL)
	$("#check_runall").on("change", runAllChanged)
})

// show the list of available checks together with checkboxes
function showChecksList() {
	$("#checkslist").empty()
	if (checksList.length === 0) {
		$("#checkslist").append(`
<div class="row">
	<div class="col">No checks available</div>
</div>`)
	} else {
		checksList.forEach(function(check) {
			$("#checks_list_table").append(`
<div class="row">
	<div class="col-sm-2">
	  <input class="form-check-input" type="checkbox" id="check_run_`+check.name+`"`+(check.enabled?" checked":"")+`>
	</div>
	<div class="col-sm-10">
	 <label class="form-check-label" for="check_run_`+check.name+`">`+check.name+`</label>
	</div>
</div>`)
			$("#check_run_"+check.name).on("change", function() {
				updateSelectAllChecks()
			})
		})
		updateSelectAllChecks()
	}
}

function runAllChanged() {
	checked = $("#check_runall").is(":checked")
	$("input[type='checkbox']").filter(':checkbox[id^="check_run_"]').each(function() {
		$(this).prop("checked", checked)
	})
}

function updateSelectAllChecks() {
	allchecked = true
	nonechecked = true
	$("input[type='checkbox']").filter(':checkbox[id^="check_run_"]').each(function() {
		allchecked &= $(this).is(":checked")
		nonechecked &= !$(this).is(":checked")
	})
	$("#check_runall").prop('indeterminate', allchecked || nonechecked ? false : true)
	$("#check_runall").prop("checked", allchecked)
}

function stopChecks() {
	// ask the server to cancel the current session; the session_end frame
	// flips the buttons back when all checks have converged.
	$.ajax({
		url: "/api/control/stop",
		type: "POST",
		headers: {"Content-Type": "application/json"},
	})

	$("#stopbutton").html(`Stopping <span class="spinner-border spinner-border-sm"></span>`)
}

// start the selected checks upon clicking the start button
function startChecks() {
	// Optimistic reset: clear the view and mark that we are waiting for the
	// authoritative session_start boundary. Any frames from the previous
	// session that are still queued in the socket are ignored until then.
	pendingSession = true
	sessionId = null
	checkStatuses = {}
	allResults = []

	$("#results_accordion").empty()
	ensureCheckAccordion("admin")
	checkStatuses["admin"] = newCheckStatus()
	updateCheckStatus("admin")

	// collect the list of checks to run
	var checksToDo = []
	var items = $("input[type='checkbox']").filter(':checked')
	for (const [key, value] of Object.entries(items)) {
		if( value.id!=null && value.id.startsWith("check_run_")) {
			var check_name = value.id.slice("check_run_".length)
			checksToDo.push(check_name)
			ensureCheckAccordion(check_name)
			checkStatuses[check_name] = newCheckStatus()
			updateCheckStatus(check_name)
		}
	}

	// get the party started
	$.ajax({
		url: "/api/control/start",
		type: "POST",
		headers: {"Content-Type": "application/json"},
		data: JSON.stringify({
			checks: checksToDo,
			ipv4: $("#af4").is(":checked"),
			ipv6: $("#af6").is(":checked"),
		}),
		success: function(data) {
			// The response carries the new session id; adopt it immediately so
			// that result frames arriving before the session_start frame are
			// not dropped (the server orders start first, but stay defensive).
			if (data && data.params && data.params.session_id) {
				sessionId = data.params.session_id
				pendingSession = false
			}
		},
	})

	// prevent double-clicking the button; the session_end frame re-enables it
	setRunningUI(true, "running")
}

// create an accordion item for a check with the given name if it does not exist
function ensureCheckAccordion(check_name) {
	if (!check_name) {
		return
	}
	if ($("#results_accordion_" + check_name).length > 0) {
		return
	}
	$("#results_accordion").append(createCheckAccordionItem(check_name))
	if (!checkStatuses[check_name]) {
		checkStatuses[check_name] = newCheckStatus()
	}
	updateCheckStatus(check_name)
}

// create an accordion item for a check with the given name
function createCheckAccordionItem(check_name) {
return `
<div class="accordion-item">
	<h2 class="accordion-header">
		<button class="accordion-button" type="button" data-bs-toggle="collapse" data-bs-target="#results_accordion_`+check_name+`">
			<div class="container-fluid">
				<div class="row">
					<div class="col-sm-5">`+check_name+`</div>
					<div class="col-sm-6"><div class="ms-auto" id="check_status_`+check_name+`"></div></div>
					<div class="col-sm-1 text-end">
						<div class="spinner-border spinner-border-sm" role="status" id="check_status_`+check_name+`_spinner"></div>
					</div>
				</div>
			</div>
		</button>
	</h2>
	<div id="results_accordion_`+check_name+`" class="accordion-collapse collapse show">
		<div class="accordion-body">
			<div class="container-fluid" id="table_`+check_name+`"></div>
		</div>
	</div>
</div>
`;
}

function filterChanged() {
	// severity filter
	severity = $("#severity_filter").val()
	switch(severity) {
	case "all":
		$(".result_level_detail").show();
		$(".result_level_info").show();
		$(".result_level_warning").show();
		break;
	case "info":
		$(".result_level_detail").hide();
		$(".result_level_info").show();
		$(".result_level_warning").show();
		break;
	case "warning":
		$(".result_level_detail").hide();
		$(".result_level_info").hide();
		$(".result_level_warning").show();
		break;
	default:
		$(".result_level_detail").hide();
		$(".result_level_info").hide();
		$(".result_level_warning").hide();
	}

	// free text filter
	textfilter = $("#textfilter").val().toLowerCase();
	$(".filter-here").each(function() {
		var show = false
		$(this).children().each(function() {
			if( textfilter.length==0 || $(this).text().toLowerCase().includes(textfilter) ) {
				show = true;
				return;
			}
		})
		if( show ) {
			$(this).show()
		} else {
			$(this).hide()
		}
	})
}

// format a result for display in the results table
function formatResult(data) {
	// when we add one, it should only be shown if it passes the severity filter
	// and the content matches the free text filter
	var disp =
		severity=="all" ||
		(severity=="info" && data.level>=1) ||
		(severity=="warning" && data.level>=2) ||
		(severity=="error" && data.level>=3);
	disp &= textfilter.length==0 ||
		data.mnemonic.toLowerCase().includes(textfilter) ||
		(String(data.details || "")).toLowerCase().includes(textfilter);

	var ts = String(data.timestamp || "")
	var timePart = ts.length > 11 ? ts.slice("YYYY-MM-DDT".length) : ts

	return `
<div class="row result_level_`+levelToName(data.level)+`" `+(disp ? "" : "style='display:none;'")+`>
  <div class="col"><div class="row filter-here">
		<div class="col-sm-2">`+timePart+`</div>
		<div class="col-sm-3 text-truncate">`+data.mnemonic+`</div>
		<div class="col-sm-7">`+(data.details || "")+`</div>
	</div></div>
</div>`;
}

// create a new check status object with all counters set to zero
function newCheckStatus() {
	return {
		detail: 0,
		info: 0,
		warning: 0,
		error: 0,
		fatal: 0,
		todo: 0,
		admin: 0,
		unknown: 0,
	};
}

// update the check status display for a given check
function updateCheckStatus(check_name) {
	if (!checkStatuses[check_name]) {
		checkStatuses[check_name] = newCheckStatus()
	}
	$("#check_status_"+check_name).html(`
<span class="result_summary_detail">Detail: `+checkStatuses[check_name].detail+`</span>
<span class="result_summary_info">Info: `+checkStatuses[check_name].info+`</span>
<span class="result_summary_warning">Warning: `+checkStatuses[check_name].warning+`</span>
<span class="result_summary_error">Error: `+checkStatuses[check_name].error+`</span>
`);
}

function levelToName(level) {
	switch(level) {
		case 0:
			return "detail";
		case 1:
			return "info";
		case 2:
			return "warning";
		case 3:
			return "error";
		case 4:
			return "fatal";
		case 5:
			return "todo";
		case 6:
			return "admin";
		default:
			return "unknown";
	}
}

function downloadResultsAsJSONL() {
    var dataStr = ""
	allResults.forEach(function(item) {
		var copy = Object.assign({}, item)
		copy.level = levelToName(copy.level).toUpperCase();
		dataStr += JSON.stringify(copy) + "\n";
	});
    var now = "" + Math.floor(new Date().getTime() / 1000);
    const dataUri = 'data:application/json; charset=utf-8,' + encodeURIComponent(dataStr);
    const exportFileDefaultName = 'netiscope_results_' + now + '.jsonl';
    const linkElement = document.createElement('a');
    linkElement.setAttribute('href', dataUri);
    linkElement.setAttribute('download', exportFileDefaultName);
    linkElement.click();
	document.body.removeChild(linkElement);
}
