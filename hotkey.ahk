#Requires AutoHotkey v2.0
#SingleInstance Force
SetCapsLockState("AlwaysOff")
A_MaxHotkeysPerInterval := 1000  ; CapsLock auto-repeat reaches PushToTalk (2 threads per hotkey):
                                 ; the default 70 per 2 s could pop a modal warning mid-dictation
SendMode("Event")              ; reliable while the PTT key is physically held
SetKeyDelay(0, 10)

; ===== CONFIG =====
SPINUP         := 80           ; ms before the bar looks at the page (the desktop keeps the mic warm)
MIN_HOLD       := 200          ; a tap shorter than this records nothing and ends quietly (grey
                               ; bar, no sound). Measured AFTER window activation + SPINUP, so the
                               ; real threshold is ~280 ms+.
CLICK_MS       := 1000         ; a press held less than this that brings back NO text is a click,
                               ; not a lost dictation: a grey bar for 2 s, no sound, no toast — and
                               ; nothing is pasted. Decided here from the press itself, never from
                               ; the dictation window's title, so it holds whatever version of the
                               ; page is open and however the window is reached (2026-11-23, the
                               ; owner: "a single click and not hold is pretty apparent"). A held
                               ; press (longer) that fails is still loud, and the page itself stays
                               ; loud for a failed upload of any length (its recording is kept).
CLIP_TIMEOUT   := 165          ; backstop; must cover the browser's batch deadline (hard-capped
                               ; at 150 s by UPLOAD_DEADLINE_MAX_MS) plus capture tail
ACT_TIMEOUT    := 0.15         ; per-attempt window-activation wait
ACT_TRIES      := 2
HOLD_CAP_MS    := 900000       ; 15 min: a hold this long is a stuck key, not a dictation. It was
                               ; 60 s, which cut every long dictation off at 1:00 and switched the
                               ; bar to TRANSCRIBING while you were still talking (2026-11-22).
                               ; Hitting it now beeps, says so, and never starts another take.
STRIP_NEWLINES := true
TRAILING_SPACE := true
ERR_SOUND      := true         ; the ONLY sound this script makes — on failure
SENTINEL       := "##DICTATION_FAILED##"   ; must match the browser's marker

; --- Focus return ---
RETURN_FOCUS   := true         ; re-activate whatever window you were in when you pressed

; AUTO_PASTE: OFF BY DEFAULT ON PURPOSE (wrong-field paste = wrong-chart risk).
AUTO_PASTE     := false

; --- On-screen state bar ---
SHOW_STATE_BAR   := true
STATE_BAR_W      := 250        ; at 100 % scaling; scaled automatically for higher DPI
STATE_BAR_H      := 38
STATE_BAR_MARGIN := 18         ; distance from the bottom-right corner of the work area
FAIL_SEEN_MS     := 4000       ; a red FAILED leaves the bar once you have used the mouse or keyboard
                               ; this long with it on screen. While you are away it waits for you.
                               ; 0 = it stays until the next press (how it was until 2026-12-24).

; --- Mouse side buttons ---
; Forward (XButton2) held = dictate. Back (XButton1): once = Enter, twice =
; click + paste, with right-click = select all + copy. See the bottom of the file.
DBLCLICK_MS    := 300          ; back-button double-press window
COPY_DELAY_MS  := 30           ; delay between Ctrl+A and Ctrl+C
PASTE_DELAY_MS := 100          ; delay after the click before Ctrl+V

; --- Phone-link clipboard poller (optional) ---
PHONE_POLL_URL := ""           ; e.g. "https://eleven.example.workers.dev" (no trailing slash)
PHONE_CODE     := ""           ; 6-char session code from the desktop page
PHONE_AUTH     := ""           ; access code; REQUIRED in shared mode (routes answer 401 without it)
PHONE_POLL_MS  := 2000
; ==================

DICT_HWND   := 0
BUSY        := false
PREV_HWND   := 0               ; the window you were in when the press started
SPACE_GUARD := false           ; swallows a still-held Space after a Ctrl+Space take
X1_WAITING  := false           ; a back-button press is waiting to see if a second one follows
PHASE       := ""              ; "hold" while a take records, "wait" while it is being transcribed
WARNED_PRESS := false          ; a press made during the wait was told it records nothing (cleared once let go)
TITLE_LIVE  := false           ; the dictation window's title has been SEEN following the page (it said
                               ; REC during a take). Until then the bar reads nothing into the title.

; ===== On-screen state bar =====
StateGui := ""
StateTxt := ""
FAIL_SEEN := 0                 ; ms of mouse/keyboard use since the failure on the bar appeared
BAR_W    := 0
BAR_H    := 0

InitStateBar() {
    global StateGui, StateTxt, SHOW_STATE_BAR, STATE_BAR_W, STATE_BAR_H, BAR_W, BAR_H
    if !SHOW_STATE_BAR
        return
    ; -DPIScale keeps sizes in raw pixels, but the point-size font still grows
    ; with display scaling — scale the box by hand so text never clips.
    BAR_W := Round(STATE_BAR_W * A_ScreenDPI / 96)
    BAR_H := Round(STATE_BAR_H * A_ScreenDPI / 96)
    ; WS_EX_NOACTIVATE (never steals focus) + WS_EX_TRANSPARENT + WS_EX_LAYERED.
    ; WS_EX_TRANSPARENT alone does NOT let clicks through to another program:
    ; without WS_EX_LAYERED the bar swallowed every click on whatever it covered
    ; in Cerner (2026-12-01, "it blocks my work"). A layered window must be given
    ; its opacity (SetLayeredWindowAttributes, LWA_ALPHA) or it never shows.
    StateGui := Gui("+AlwaysOnTop -Caption +ToolWindow +E0x08000000 +E0x00000020 +E0x00080000 -DPIScale", "Dictation state")
    DllCall("SetLayeredWindowAttributes", "Ptr", StateGui.Hwnd, "UInt", 0, "UChar", 230, "UInt", 2)
    StateGui.MarginX := 0
    StateGui.MarginY := 0
    StateGui.SetFont("s13 bold cWhite", "Segoe UI")
    StateTxt := StateGui.Add("Text", "w" BAR_W " h" BAR_H " Center +0x200", "")
}

ShowState(msg, bg) {
    global StateGui, StateTxt, SHOW_STATE_BAR, STATE_BAR_MARGIN, BAR_W, BAR_H
    if (!SHOW_STATE_BAR || !IsObject(StateGui))
        return
    SetTimer(HideState, 0)             ; a new state cancels an earlier flash's pending hide
    SetTimer(HideWhenSeen, 0)          ; ...and an earlier failure's
    try {
        StateGui.BackColor := bg
        StateTxt.Value := msg
        ; Work area (not full screen) keeps the bar above the taskbar.
        MonitorGetWorkArea(MonitorGetPrimary(), &wl, &wt, &wr, &wb)
        x := wr - BAR_W - STATE_BAR_MARGIN
        y := wb - BAR_H - STATE_BAR_MARGIN
        StateGui.Show("NoActivate x" x " y" y " w" BAR_W " h" BAR_H)
    }
}

HideState() {
    global StateGui, SHOW_STATE_BAR
    if (!SHOW_STATE_BAR || !IsObject(StateGui))
        return
    try StateGui.Hide()
}

FlashState(msg, bg, ms) {
    ShowState(msg, bg)
    SetTimer(HideState, -ms)
}

; A failure stays up until you have SEEN it: FAIL_SEEN_MS of mouse or keyboard
; use while it is on screen, then it goes. It used to flash for 2.5 s (missed
; by anyone looking away during a long wait) and then to stay until the next
; press, covering Cerner for as long as you did not dictate again (2026-12-24,
; "why is this so persistent"). Time away from the computer does not count.
; stays = true keeps it until the next press: only for a failure that still
; needs you (the recording may still be running, the text on the clipboard may
; be wrong, or a dictation you were told would come back did not).
FailState(msg, stays := false) {
    global FAIL_SEEN, FAIL_SEEN_MS
    ShowState(msg, "B91C1C")
    FAIL_SEEN := 0
    if (!stays && FAIL_SEEN_MS > 0)
        SetTimer(HideWhenSeen, 250)
}

HideWhenSeen() {
    global FAIL_SEEN, FAIL_SEEN_MS
    Critical                           ; a press must never land between the check and the hide
    if AnyPttHeld()                    ; still holding and talking: the time starts at the release
        return
    if (A_TimeIdlePhysical < 1000)     ; you are at the computer (this script's own keys don't count)
        FAIL_SEEN += 250
    if (FAIL_SEEN < FAIL_SEEN_MS)
        return
    SetTimer(HideWhenSeen, 0)
    HideState()
}

InitStateBar()

; ===== The dictation window's title is the page's state =====
; It can be read without focus. The page (worker.js, applyWindowState) puts
; these words in it, and this script looks for them — change them in both:
;   "OFFLINE"    a take is running and the page cannot reach its server
;   "REC" / "Working"  a take is recording / being transcribed
;   "Too short"     a click the page heard no words in (informational: this
;                   script judges a click by the press itself, CLICK_MS)
;   "will retry"    a failed take whose recording is transcribed by itself later
;   "Recovered"     ...and it was: the text is the newest note in the page
;   "not recovered" ...and it could not be: retry it in the page, or redictate
; The words are matched with case, so "Recovered" never matches "not recovered".
DictTitle() {
    global DICT_HWND
    t := ""
    try t := WinGetTitle("ahk_id " DICT_HWND)
    return t
}
TitleHas(word) => InStr(DictTitle(), word, true) > 0

; The page writes its outcome into its title just before it writes the
; clipboard; give the browser a moment to pass a fresh title to the window.
SettledTitle(ms := 500) {
    deadline := A_TickCount + ms
    loop {
        t := DictTitle()
        if (InStr(t, "Too short", true) || InStr(t, "FAILED", true) || InStr(t, "Done", true) || InStr(t, "Check", true) || InStr(t, "Recovered", true))
            return t
        if (A_TickCount >= deadline)
            return t
        Sleep(50)
    }
}

; A failed LONG take is transcribed by the page itself once its server answers
; again, into its notes list (never the clipboard: you may be in another chart
; by then). Its title then says "Recovered"; this puts that on the bar, which
; is what you see from Cerner.
SetTimer(WatchForRecovered, 1000)
WatchForRecovered() {
    global BUSY, DICT_HWND
    static shown := "", lost := false
    if (BUSY || !DICT_HWND || !WinExist("ahk_id " DICT_HWND))
        return
    t := DictTitle()
    if (InStr(t, "not recovered", true)) {
        if (!lost) {
            FailState("⚠ NOT RECOVERED — RETRY IN APP", true)
            Fail("A saved dictation could NOT be transcribed by itself. Open the dictation window: retry it there, or redictate it.")
        }
        lost := true
        return
    }
    lost := false
    rec := InStr(t, "Recovered", true) > 0
    if (rec && shown != t) {
        ShowState("↺ RECOVERED — IN NOTES", "B45309")
        Notify("A failed dictation was recovered: it is the newest note in the dictation window. Nothing was pasted — copy it from there.")
    }
    shown := rec ? t : ""
}

; ===== Phone-link poller (non-blocking) =====
LAST_DELIVERY_ID := ""
POLL_SEEDED      := false      ; first good poll only baselines — never copy a stale delivery

if (PHONE_POLL_URL != "" && PHONE_CODE != "")
    SetTimer(PollPhoneDelivery, 250)   ; fast tick; actual request rate is PHONE_POLL_MS

; The old version blocked in WaitForResponse(5), which froze hotkey handling for up
; to 5 s — a CapsLock press during a slow poll arrived late and read as a "tap".
; Now the request runs in the background and each tick only checks it.
PollPhoneDelivery() {
    global PHONE_POLL_URL, PHONE_CODE, PHONE_AUTH, PHONE_POLL_MS, BUSY
    static req := "", sentAt := 0, nextAt := 0
    if BUSY                            ; never fight the PTT clipboard handshake
        return

    if IsObject(req) {                 ; a request is in flight — check without blocking
        done := false
        try done := req.WaitForResponse(0)
        catch {
            req := ""
            return
        }
        if !done {
            if (A_TickCount - sentAt > 5000) {
                try req.Abort()
                req := ""
            }
            return
        }
        status := 0, body := ""
        try {
            status := req.Status
            body   := req.ResponseText
        }
        req := ""
        if (status = 200)              ; only a real answer may set the baseline
            HandlePhoneBody(body)
        return
    }

    if (A_TickCount < nextAt)
        return
    nextAt := A_TickCount + PHONE_POLL_MS
    try {
        r := ComObject("WinHttp.WinHttpRequest.5.1")
        r.Open("GET", PHONE_POLL_URL "/api/session/" PHONE_CODE "/latest", true)
        if (PHONE_AUTH != "")
            r.SetRequestHeader("x-phone-auth", PHONE_AUTH)
        r.Send()
        req := r
        sentAt := A_TickCount
    }
    ; network blip — next tick retries; stay silent
}

HandlePhoneBody(body) {
    global LAST_DELIVERY_ID, POLL_SEEDED, STRIP_NEWLINES, TRAILING_SPACE
    if (RegExMatch(body, '"delivery_id"\s*:\s*"((?:[^"\\]|\\.)*)"', &mId)
        && RegExMatch(body, '"text"\s*:\s*"((?:[^"\\]|\\.)*)"', &mTxt)
        && mId[1] != "") {
        if !POLL_SEEDED {
            LAST_DELIVERY_ID := mId[1]         ; baseline only
        } else if (mId[1] != LAST_DELIVERY_ID) {
            LAST_DELIVERY_ID := mId[1]
            txt := JsonUnescape(mTxt[1])
            if STRIP_NEWLINES
                txt := RegExReplace(txt, "\R+", " ")
            txt := Trim(RegExReplace(txt, " +", " "))
            if (txt != "") {
                if TRAILING_SPACE
                    txt .= " "
                A_Clipboard := txt
                Notify("Phone transcript on clipboard.")
            }
        }
    }
    POLL_SEEDED := true
}

JsonUnescape(s) {
    s := StrReplace(s, "\\", Chr(1))   ; protect escaped backslashes first
    s := StrReplace(s, '\"', '"')
    s := StrReplace(s, "\n", "`n")
    s := StrReplace(s, "\r", "`r")
    s := StrReplace(s, "\t", A_Tab)
    s := StrReplace(s, "\/", "/")
    while RegExMatch(s, "\\u([0-9A-Fa-f]{4})", &m)
        s := StrReplace(s, m[0], Chr(Integer("0x" m[1])))
    return StrReplace(s, Chr(1), "\")
}

; ===== Feedback: toasts are silent; the only audio is ErrBeep on failure =====
Notify(msg) {
    TrayTip(msg, "Dictation", 16)          ; 16 = no notification sound
}
ErrBeep() {
    global ERR_SOUND
    if ERR_SOUND
        SoundPlay("*16")
}
Fail(msg) {
    ErrBeep()
    Notify(msg)
}

ActivateWindow(hwnd) {
    global ACT_TIMEOUT, ACT_TRIES
    if (!hwnd || !WinExist("ahk_id " hwnd))
        return false
    if WinActive("ahk_id " hwnd)
        return true
    Loop ACT_TRIES {
        try WinActivate("ahk_id " hwnd)
        if WinWaitActive("ahk_id " hwnd, , ACT_TIMEOUT)
            return true
    }
    return WinActive("ahk_id " hwnd) ? true : false
}

; Re-activate the window that was focused when the press began. Returns true
; only if that exact window is now foreground — the guard auto-paste needs.
ReturnFocus() {
    global PREV_HWND, DICT_HWND, RETURN_FOCUS
    if (!RETURN_FOCUS || !PREV_HWND || PREV_HWND = DICT_HWND)
        return false
    if !WinExist("ahk_id " PREV_HWND)
        return false
    ActivateWindow(PREV_HWND)
    return WinActive("ahk_id " PREV_HWND) ? true : false
}

; Wait for transcript or sentinel. Unlike a single long ClipWait, this notices
; when the dictation window loses focus (the browser cannot write the clipboard
; without it) and says so, instead of silently running out the 165 s clock.
; It also says when the page cannot reach its server (the page keeps trying,
; and sends the recording again once it can) — only when this take's title was
; seen following the page (readTitle), never from a title that may be stale.
WaitForTranscript(label := "TRANSCRIBING…", readTitle := false) {
    global CLIP_TIMEOUT, DICT_HWND
    deadline := A_TickCount + CLIP_TIMEOUT * 1000
    shown := label
    nextLook := 0
    while (A_TickCount < deadline) {
        if ClipWait(0.25, 1)
            return true
        if (A_TickCount < nextLook)
            continue
        nextLook := A_TickCount + 500
        if !WinActive("ahk_id " DICT_HWND)
            want := "⚠ REFOCUS DICTATION", color := "7C2D12"
        else if (readTitle && TitleHas("OFFLINE"))
            want := "TRANSCRIBING — NO CONNECTION", color := "9A3412"
        else
            want := label, color := "B45309"
        if (want != shown) {
            shown := want
            ShowState(want, color)
        }
    }
    return false
}

; ===== Shared push-to-talk engine (CapsLock, Ctrl+Space AND the mouse's Forward button) =====
; isHeld()      → true while the PTT key/chord/button is physically held
; waitRelease() → blocks until the PTT key is physically released
PushToTalk(isHeld, waitRelease) {
    global DICT_HWND, BUSY, PHASE, WARNED_PRESS
    ; A back-button Enter still waiting to fire was meant for Cerner; once the
    ; take focuses the dictation window it would land there instead.
    CancelPendingEnter()
    if BUSY {
        ; Another take owns the dictation window. NEVER block here: this thread
        ; interrupts that take's, which cannot go on until this one returns (it
        ; used to wait for this key's release, freezing the other take's
        ; clipboard watch). During that take's hold this is just the key's
        ; auto-repeat. While it is still being transcribed, THIS press records
        ; nothing — it used to be swallowed without a word, so a dictation
        ; spoken then was simply lost (2026-11-24). Say so at once.
        if (PHASE = "wait" && !WARNED_PRESS) {
            WARNED_PRESS := true
            ShowState("⚠ WAIT — NOT RECORDING", "B91C1C")
            ErrBeep()
            SetTimer(ClearWarnedPress, 50)
        }
        return
    }
    if WARNED_PRESS {
        ; Still the press made during the previous take's wait (CapsLock's
        ; auto-repeat brings it here once that take is done). A take started
        ; now would begin in the middle of what is being said and lose its
        ; start without a word, so it waits for the release. The bar is left
        ; alone: it shows the previous take's outcome, and this press was
        ; already told it records nothing.
        waitRelease()
        return
    }
    if (!DICT_HWND || !WinExist("ahk_id " DICT_HWND)) {
        FailState("⚠ NOT REGISTERED")
        Fail("Register dictation window first (Win+F12).")
        waitRelease()
        return
    }
    BUSY := true
    PHASE := "hold"
    try {
        RunTake(isHeld, waitRelease)
    } catch as err {
        FailState("⚠ SCRIPT ERROR", true)
        Fail("Dictation script error: " err.Message " — nothing was pasted.")
    } finally {
        BUSY := false                  ; can never stick, whatever happened above
        PHASE := ""
    }
}

; True while any push-to-talk input is physically held.
AnyPttHeld() => GetKeyState("CapsLock", "P") || GetKeyState("XButton2", "P") || (GetKeyState("Space", "P") && GetKeyState("Ctrl", "P"))

ClearWarnedPress() {
    global WARNED_PRESS
    if !AnyPttHeld() {
        WARNED_PRESS := false
        SetTimer(ClearWarnedPress, 0)
    }
}

RunTake(isHeld, waitRelease) {
    global DICT_HWND, SPINUP, MIN_HOLD, CLICK_MS, HOLD_CAP_MS, CLIP_TIMEOUT, TITLE_LIVE
    global STRIP_NEWLINES, TRAILING_SPACE, SENTINEL, PREV_HWND, AUTO_PASTE, PHASE

    A_Clipboard := ""
    PREV_HWND := WinActive("A")        ; remember where you were BEFORE stealing focus
    ; The page's title is readable only when the registered window IS the
    ; dictation page (its title always says "Dictation"). A remote-desktop
    ; client's title never says REC: there, the bar works as it did before the
    ; title cues (RECORDING at the press), never as a dead mic.
    pageTitle := DictTitle()
    titleOk := InStr(pageTitle, "Dictation", true) > 0
    failedBefore := InStr(pageTitle, "FAILED", true) > 0  ; an earlier take's FAILED is not this one's
    ; "Dictation" in the title does NOT prove the title follows the page: the
    ; installed app's own name says it too. In the field the bar said MIC
    ; STARTING, then a red MIC NOT STARTED with a sound and a toast, on every
    ; take, while the page was recording and transcribing fine — the title it
    ; read never said REC (2026-12-01). So the bar waits for REC only on a
    ; window whose title has been SEEN saying REC on an earlier take
    ; (TITLE_LIVE); otherwise it says RECORDING at the press, as before the
    ; title cues. And a missing REC is never a failure: only the page's own
    ; FAILED appearing is (the page gives a mic 5 s to start, then writes
    ; FAILED).
    waitRec := titleOk && TITLE_LIVE

    if !ActivateWindow(DICT_HWND) {
        FailState("⚠ NO FOCUS")
        Fail("Could not focus the dictation window.")
        waitRelease()
        return
    }

    Send("{F13}")
    Sleep(SPINUP)

    ; Wait for release via PHYSICAL key state; the cap only catches a stuck key.
    ; On a window whose title follows the page, RECORDING is shown only once
    ; the title says REC — the recorder is running (a mic the page has to open
    ; afresh can take a second or more, and words said before it starts are
    ; not recorded). While you talk, the title also says when the page cannot
    ; reach its server, so a long dictation into a dead connection is known
    ; while it is spoken.
    startTick := A_TickCount
    capped := false
    offline := false
    titleRec := false                  ; the title said REC during THIS take: it follows the page now
    micFailed := false
    shown := ""
    nextLook := A_TickCount
    while isHeld() {
        if (A_TickCount - startTick > HOLD_CAP_MS) {
            capped := true
            break
        }
        if (A_TickCount >= nextLook) {
            nextLook := A_TickCount + 100
            t := titleOk ? DictTitle() : ""
            if (!titleRec && InStr(t, "REC", true))
                titleRec := true
            nowOff := titleRec && InStr(t, "OFFLINE", true) > 0
            ; FAILED appearing now (not left over from an earlier take) is THIS
            ; press: the mic did not start, or it died mid-take (the page's
            ; alarm). Either way, what is said from here is not recorded.
            failedNow := InStr(t, "FAILED", true) > 0
            if (failedNow && !failedBefore && !micFailed) {
                micFailed := true
                ErrBeep()
                Notify(titleRec ? "The microphone FAILED during this dictation. Let go and check the dictation window before trusting the text."
                                : "The microphone did NOT start: nothing you say now is recorded. Let go and check the dictation window.")
            }
            failedBefore := failedNow
            if micFailed {
                want := titleRec ? "⚠ MIC FAILED — LET GO" : "⚠ MIC NOT STARTED — LET GO", color := "B91C1C"
            } else if (titleRec || !waitRec) {
                want := nowOff ? "● REC — NO CONNECTION" : "● RECORDING"
                color := nowOff ? "9A3412" : "B91C1C"
            } else
                want := "○ MIC STARTING — WAIT", color := "B45309"   ; no sound, no toast: a wait, not a failure
            if (want != shown) {
                shown := want
                ShowState(want, color)
            }
            if (nowOff != offline) {
                offline := nowOff
                if offline {
                    ErrBeep()
                    Notify("The dictation window can't reach its server. Keep going: the recording is kept, and it is sent when the connection is back.")
                }
            }
        }
        Sleep(15)
    }
    heldMs := A_TickCount - startTick
    PHASE := "wait"                    ; from the release on, a new press records nothing: PushToTalk says so
    if titleRec
        TITLE_LIVE := true             ; seen following the page: later takes wait for its REC

    ; Stop recording. Refocus FIRST and verify — never fire F14 into Cerner.
    if (!ActivateWindow(DICT_HWND) && !ActivateWindow(DICT_HWND)) {
        FailState("⚠ COULD NOT STOP", true)
        Fail("Could not refocus the dictation window to stop recording. Stop it there manually. Nothing was pasted.")
        return
    }
    Send("{F14}")
    Sleep(20)
    Send("{F14}")                      ; cheap insurance; browser ignores the 2nd

    capMin := Round(HOLD_CAP_MS / 60000)
    if capped {
        ErrBeep()
        Notify("Recording STOPPED at the " capMin "-minute limit: anything said after that was NOT recorded. Let go of the key or button.")
    }

    if (heldMs < MIN_HOLD) {
        ; A tap, not a dictation: nothing to wait for and nothing to alarm about.
        FlashState("TAP — NOTHING RECORDED", "4B5563", 1200)
        ReturnFocus()
        return
    }

    ; Keep the dictation window focused until the clipboard write lands.
    label := capped ? "⚠ STOPPED AT " capMin " MIN — TRANSCRIBING…" : "TRANSCRIBING…"
    ShowState(label, "B45309")
    if !WaitForTranscript(label, titleRec) {
        FailState("⚠ TIMED OUT")
        Fail("Dictation FAILED: no transcript after " CLIP_TIMEOUT " s. Nothing was pasted. Check the dictation window.")
        ReturnFocus()
        if capped
            waitRelease()              ; never let a still-held key start another take
        return
    }

    txt := A_Clipboard

    ; Tolerant check: a sentinel with stray whitespace must still count as failure,
    ; never as text to paste into a chart.
    if InStr(txt, SENTINEL) {
        A_Clipboard := ""
        ; A click, not a dictation: a press under CLICK_MS that brought back no
        ; text. Grey for 2 s, no sound, no toast, nothing pasted. Whatever the
        ; reason (nothing said, or a word the page could not send — it keeps
        ; that recording and says so itself), the next step is the same: press
        ; and hold to dictate.
        if (!capped && heldMs < CLICK_MS) {
            FlashState("TOO SHORT — NOT PASTED", "4B5563", 2000)
            ReturnFocus()
            return
        }
        ; "will retry" tells you NOT to redictate: read it only from a title
        ; seen following this take, never from one that may be an older take's.
        title := titleRec ? SettledTitle() : ""
        if InStr(title, "will retry", true) {
            FailState("⚠ FAILED — WILL RETRY")
            Fail("Dictation FAILED: nothing was pasted. The recording is SAVED in the dictation window and is transcribed into its notes by itself once the connection is back — do not redictate.")
        } else {
            FailState("⚠ FAILED")
            Fail("Dictation FAILED: nothing was pasted. The dictation window says why (and offers Retry when the recording was kept).")
        }
        ReturnFocus()
        if capped
            waitRelease()
        return
    }

    cleaned := txt
    if STRIP_NEWLINES
        cleaned := RegExReplace(cleaned, "\R+", " ")
    cleaned := Trim(RegExReplace(cleaned, " +", " "))
    if (cleaned = "") {
        A_Clipboard := ""
        FailState("⚠ EMPTY")
        Fail("Dictation FAILED: the transcript was empty. Nothing was pasted.")
        ReturnFocus()
        if capped
            waitRelease()
        return
    }
    if TRAILING_SPACE
        cleaned .= " "

    if (cleaned != txt) {              ; usually a no-op (browser already cleaned it)
        A_Clipboard := cleaned
        ClipWait(2, 1)
    }

    ; Text came back, so the page DID record. If its title never said REC, the
    ; title does not follow the page here (or no longer does): stop reading
    ; it, so the next take shows RECORDING at the press instead of MIC STARTING.
    if !titleRec
        TITLE_LIVE := false

    ; SUCCESS: silent — unless the page says to check the text (its title reads
    ; "Check": the mic started late so the first words may be missing, voices
    ; were cut, or the transcript may be incomplete). Then the bar stays amber
    ; until the next press. Read before focus leaves (the title follows the
    ; clipboard by a moment) — and only from a title seen following this take:
    ; a title stuck on an older take's FAILED would turn every good take into
    ; a red "COPIED — VERIFY IT" that stays up.
    outTitle := titleRec ? SettledTitle() : ""
    checkIt := InStr(outTitle, "Check", true) > 0
    ; text came back, but the page says something went wrong ("LINK DOWN" is
    ; the page's FAILED while a phone link is also down)
    redIt := InStr(outTitle, "FAILED", true) > 0 || InStr(outTitle, "LINK DOWN", true) > 0
    ; Hand focus back; paste only onto the exact original window.
    pasted := ReturnFocus()
    if (AUTO_PASTE && pasted)
        Send("^v")
    if capped {
        ; The text is real but stops at the limit: say so until the next press,
        ; and never let the still-held key start another take.
        ShowState("⚠ STOPPED AT " capMin " MIN — CHECK THE END", "B45309")
        waitRelease()
        return
    }
    if redIt {
        FailState(AUTO_PASTE && pasted ? "⚠ PASTED — VERIFY IT" : "⚠ COPIED — VERIFY IT", true)
        Fail("Copied, but the dictation window reports a PROBLEM with this take (the mic dropped, or the text is partial). Verify it before using it.")
        return
    }
    if checkIt {
        ShowState(AUTO_PASTE && pasted ? "⚠ PASTED — CHECK IT" : "⚠ READY — CHECK IT", "B45309")
        Notify("Copied, but CHECK it: the dictation window says why (e.g. the mic started late and the first words may be missing).")
        return
    }
    FlashState(AUTO_PASTE && pasted ? "✓ PASTED" : "✓ READY", "15803D", 900)
}

; ===== Key-state helpers =====
CapsHeld()     => GetKeyState("CapsLock", "P")
CapsRelease()  => KeyWait("CapsLock", "P")
; Chord counts as held only while BOTH keys are down — releasing either stops.
ChordHeld()    => GetKeyState("Space", "P") && GetKeyState("Ctrl", "P")
SpaceRelease() => KeyWait("Space", "P")
X2Held()       => GetKeyState("XButton2", "P")
X2Release()    => KeyWait("XButton2", "P")

; Clears the Space guard once Space is physically up.
ClearSpaceGuard() {
    global SPACE_GUARD
    if !GetKeyState("Space", "P") {
        SPACE_GUARD := false
        SetTimer(ClearSpaceGuard, 0)
    }
}

; ===== Register the dictation window: focus it, press Win+F12 =====
#F12::
{
    global DICT_HWND, TITLE_LIVE
    DICT_HWND := WinActive("A")
    TITLE_LIVE := false                ; a new window must show it follows the page before the bar reads it
    title := ""
    try title := WinGetTitle("ahk_id " DICT_HWND)
    ; Show WHICH window got registered — catches registering Cerner by mistake.
    Notify("Dictation window registered:`n" (title != "" ? title : "(untitled window)"))
}

; Two threads per push-to-talk hotkey: a press (or CapsLock's auto-repeat)
; while a take runs must reach PushToTalk, which ignores a repeat during the
; hold and SAYS that a press during the transcription wait records nothing.
; With one thread it was dropped before any code ran.
#MaxThreadsPerHotkey 2

; ===== Push-to-talk #1: hold CapsLock =====
*CapsLock::PushToTalk(CapsHeld, CapsRelease)

; ===== Push-to-talk #2: hold Ctrl+Space (no-mouse-button fallback) =====
; Identical pipeline. Releasing EITHER key stops recording. If Ctrl is let go
; first, Space auto-repeat is swallowed (SPACE_GUARD) so it can't type spaces
; or "click" a focused button in the dictation window.
$^Space::
{
    global SPACE_GUARD
    SPACE_GUARD := true
    SetTimer(ClearSpaceGuard, 50)
    PushToTalk(ChordHeld, SpaceRelease)
}

#HotIf SPACE_GUARD
*Space::return
#HotIf

; ===== Push-to-talk #3: hold the mouse's Forward button (XButton2) =====
; Identical pipeline. The button never does browser-Forward while this runs.
*XButton2::PushToTalk(X2Held, X2Release)
#MaxThreadsPerHotkey 1

; ===== Mouse Back button (XButton1) =====
; Once: Enter. Twice within DBLCLICK_MS: click where the pointer is, then paste.
; Held with a right-click: select all, then copy.
; Because Back+right-click is a combination, the plain Back action runs when the
; button is RELEASED (and only if no right-click happened while it was held).
; None of these act while a take is running.

FireEnter() {
    global X1_WAITING, BUSY
    X1_WAITING := false
    if BUSY                            ; a take began meanwhile: focus is on the dictation window
        return
    SendEvent("{Enter}")
}

CancelPendingEnter() {
    global X1_WAITING
    X1_WAITING := false
    SetTimer(FireEnter, 0)
}

; Click + paste, but never the failure marker into a chart. A marker left on
; the clipboard is an old outcome (that take already said so when it ended),
; so this is not a new failure: it is cleared, the bar says there was nothing
; to paste, and nothing is clicked or pasted. No sound, nothing that stays up.
ClickPaste() {
    global SENTINEL, PASTE_DELAY_MS
    if InStr(A_Clipboard, SENTINEL) {
        A_Clipboard := ""
        FlashState("NOTHING TO PASTE", "4B5563", 2000)
        return
    }
    Click
    Sleep(PASTE_DELAY_MS)
    SendEvent("^v")
}

XButton1 & RButton::
{
    global BUSY, COPY_DELAY_MS
    if BUSY
        return
    CancelPendingEnter()
    SendEvent("^a")
    Sleep(COPY_DELAY_MS)
    SendEvent("^c")
    KeyWait("RButton")
    KeyWait("XButton1")
}

*XButton1::
{
    global BUSY, X1_WAITING, DBLCLICK_MS
    if BUSY
        return
    if X1_WAITING {                    ; second press: click + paste instead of Enter
        CancelPendingEnter()
        ClickPaste()
        return
    }
    X1_WAITING := true
    SetTimer(FireEnter, -DBLCLICK_MS)
}

; Shift+CapsLock toggles real caps lock — and restores AlwaysOff when turning
; it off (plain SetCapsLockState(0) would silently drop the AlwaysOff lock).
+CapsLock::
{
    if GetKeyState("CapsLock", "T")
        SetCapsLockState("AlwaysOff")
    else
        SetCapsLockState("On")
}

; Emergency reload (also clears a stuck BUSY state)
^!q::Reload()
