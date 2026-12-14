// src/program/serve/tenvor_session.cpp - Tenvor Blackwell Engine: the one slot's erase, seal and match
// (--tenvor-session on).
//
// Added by Tenvor Compute LLC to its fork of Basalt v0.7.3 (MIT, see LICENSE). The rule this file and the gates in
// request_restore.cpp / request_finish.cpp / batch_round.cpp implement: the engine reuses nothing of an earlier request
// unless the request names, by `reuse=<epoch>`, the one prefix a TBSEAL kept, or is a later run of the same request
// (`cont=1`, right after the run it continues). Every other request starts by erasing the slot (tb_forget_body).
#include "state.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <random>

namespace basalt::program::serve {

namespace {

// The host bytes of a checkpoint's running state, zeroed before the buffers go back to the pool.
uint64_t zero_checkpoint(ConvCheckpoint& c) {
    uint64_t n = 0;
    for (basalt::core::CheckpointBytes* b : {&c.state_a, &c.state_b, &c.state_c, &c.state_d, &c.state_e}) {
        if (!b->empty()) std::memset(b->data(), 0, b->size());
        n += b->size();
    }
    for (ConvCheckpoint& part : c.stage_parts) n += zero_checkpoint(part);
    return n;
}

uint64_t zero_checkpoints(std::vector<ConvCheckpoint>& v) {
    uint64_t n = 0;
    for (ConvCheckpoint& c : v) n += zero_checkpoint(c);
    v.clear();
    return n;
}

uint64_t random_u64() {
    std::random_device rd;
    uint64_t v = ((uint64_t) rd() << 32) ^ (uint64_t) rd();
    v ^= (uint64_t) std::chrono::high_resolution_clock::now().time_since_epoch().count() * 0x9E3779B97F4A7C15ull;
    return v;
}

}  // namespace

void Runtime::tb_init() {
    tb_session = o.tenvor_session;
    do tb_boot = random_u64(); while (tb_boot == 0);
    // the first epoch is a random value below 2^62 (never 0, room to count up): a handle of another process matches
    // one of this process's epochs only by a 2^-62 chance, and the bridge also compares tb_boot
    do tb_epoch = random_u64() & ((1ull << 62) - 1); while (tb_epoch < (1ull << 20));
}

void Runtime::tb_issue_cont(bool ok) {
    tb_cont_token = 0;
    if (ok) do tb_cont_token = random_u64(); while (tb_cont_token == 0);
}

void Runtime::tb_forget_body(bool between, int64_t* tokens, int64_t* checkpoints, uint64_t* host_zeroed) {
    ckd_finish();   // a checkpoint save still landing goes first
    int64_t held = (int64_t) live.size();
    int64_t cks = (int64_t) checks.size();
    uint64_t zeroed = zero_checkpoints(checks);
    for (int b = 0; b < (int) bs.size(); ++b) {
        BSlot& sl = bs[(size_t) b];
        held = std::max<int64_t>(held, (int64_t) sl.ids.size());
        cks += (int64_t) sl.checks.size();
        zeroed += zero_checkpoints(sl.checks);
        sl.cached = false;
        sl.partial = false;
        sl.partial_from0 = false;
        sl.partial_chunk = 0;
        sl.partial_prompt.clear();
        sl.partial_imgs.clear();
        sl.ids.clear();
        sl.imgs.clear();
        if (!sl.active) sl.sfx = nullptr;   // the slot's prompt-lookup table: a new one at its next admission
        // between requests the cells go back to the pool too (upstream's own drop of an unheld slot); inside a request
        // its admission has already backed the cells it reads into, so they stay (the read rewrites every one it uses
        // from position 0, and no id names the old ones)
        if (between && !sl.active) drop_slot(b);
    }
    live.clear();
    live_imgs.clear();
    live_ok = false;
    // nothing may be parked in a tenvor session (park_current refuses), but should anything be: gone too
    if (conversations) {
        while (conversations->size() > 0) {
            basalt::core::SavedConversation sc = conversations->take(0);
            zeroed += zero_checkpoint(sc.live) + zero_checkpoints(sc.checkpoints);
        }
        (void) conversations->take_reuse(nullptr);
        (void) conversations->take_spilled();
        conversations->segment_pool().clear();
    }
    if (between) shed_park_pool();
    if (between) {   // between requests only: a cold request keeps the prompt it was sent by handle
        std::lock_guard<std::mutex> lk(gent_mu);
        prompts.clear();
        gent_ids.clear();
    }
    tb_sealed = false;
    tb_sealed_n = 0;
    tb_last_turn_at = -1;
    tb_last_prompt_n = 0;
    tb_last_reused = 0;
    tb_last_prefix.clear();
    tb_cont_token = 0;
    ram_low_steady = false;   // the RAM guard's memory of earlier requests' pressure (round 6, item 5)
    if (!tb_forget_engine(between)) tb_fault = true;   // prompt-lookup table, draft policies, the drafter's context rows
    ++tb_forgets;
    if (tokens != nullptr) *tokens = held;
    if (checkpoints != nullptr) *checkpoints = cks;
    if (host_zeroed != nullptr) *host_zeroed = zeroed;
}

bool Runtime::tb_command(const std::string& line) {
    const char* cmd = line.rfind("TBFORGET", 0) == 0 ? "TBFORGET"
                    : line.rfind("TBSEAL", 0) == 0 ? "TBSEAL"
                    : line.rfind("TBMATCH", 0) == 0 ? "TBMATCH"
                    : line.rfind("TBSTATE", 0) == 0 ? "TBSTATE" : nullptr;
    if (cmd == nullptr) return false;
    const auto answer = [](const std::string& s) {
        std::printf("%s\n", s.c_str());
        std::fflush(stdout);
    };
    if (!tb_session) { answer(std::string("ERR ") + cmd + ": needs --tenvor-session"); return true; }
    if (tb_fault) { answer(std::string("ERR ") + cmd + ": tb_forget_incomplete"); return true; }
    if (batch_on()) { answer(std::string("ERR ") + cmd + ": busy"); return true; }
    // guard 1 fired: nothing of this process is sealed for a later request (review round 9)
    if (std::strcmp(cmd, "TBSEAL") == 0 && slot_session(0).tb_short()) { answer("ERR TBSEAL: tb_short_refused"); return true; }
    char head[256];
    tb_cont_token = 0;   // every TB command ends the last run's continuation token (TBSTATE and TBMATCH too)
    if (std::strcmp(cmd, "TBSTATE") == 0) {
        std::snprintf(head, sizeof head, "TBSTATE epoch=%llu sealed=%d held=%lld checks=%zu forgets=%llu boot=%016llx",
                      (unsigned long long) tb_epoch, tb_sealed ? 1 : 0, (long long) (tb_sealed ? tb_sealed_n : 0),
                      checks.size() + (bs.empty() ? 0 : bs[0].checks.size()), (unsigned long long) tb_forgets,
                      (unsigned long long) tb_boot);
        if (slot_session(0).tb_short()) std::strcat(head, " short=1");   // guard 1 fired: the process must be replaced
        answer(head);
        return true;
    }
    tb_cont_token = 0;
    if (std::strcmp(cmd, "TBFORGET") == 0) {
        const auto t0 = Clock::now();
        int64_t tokens = 0, cks = 0;
        uint64_t zeroed = 0;
        tb_forget_body(true, &tokens, &cks, &zeroed);
        // a forget whose engine part did not complete is no forget: the caller must replace the process
        if (tb_fault) { answer("ERR TBFORGET: tb_forget_incomplete"); return true; }
        const double ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
        // <forgets> <tokens> <checkpoints> <zeroed card bytes: 0, the cells are returned and unreachable, not cleared>
        // <ms> <host checkpoint bytes zeroed>
        std::snprintf(head, sizeof head, "TBFORGOT %llu %lld %lld 0 %.3f %llu", (unsigned long long) tb_forgets,
                      (long long) tokens, (long long) cks, ms, (unsigned long long) zeroed);
        answer(head);
        return true;
    }
    if (std::strcmp(cmd, "TBMATCH") == 0) {
        char* e1 = nullptr;
        char* e2 = nullptr;
        const unsigned long long handle = std::strtoull(line.c_str() + 7, &e1, 10);
        const unsigned long long epoch = std::strtoull(e1, &e2, 10);
        if (e1 == line.c_str() + 7 || e2 == e1) { answer("ERR TBMATCH <handle> <epoch>"); return true; }
        HeldPrompt p;
        {
            std::lock_guard<std::mutex> lk(gent_mu);
            const auto it = prompts.find(handle);
            if (it == prompts.end()) { answer("ERR the held prompt is gone"); return true; }
            p = it->second;
        }
        const int64_t n = (int64_t) p.ids.size();
        bool exact = false;
        if (tb_sealed && tb_epoch == epoch && !p.media && n > tb_sealed_n)
            for (const ConvCheckpoint& c : checks)
                if ((int64_t) c.ids.size() == tb_sealed_n && c.imgs.empty() &&
                    std::memcmp(c.ids.data(), p.ids.data(), (size_t) tb_sealed_n * sizeof(int32_t)) == 0)
                    exact = true;
        std::snprintf(head, sizeof head, "TBMATCH %llu %llu %lld %lld %d", handle, epoch, (long long) n,
                      (long long) (exact ? tb_sealed_n : 0), exact ? 1 : 0);
        answer(head);
        return true;
    }
    // TBSEAL: keep exactly the turn checkpoint of the last request's prompt (the history before the new assistant turn)
    // and the K/V cells before it; nothing past it, and nothing else, stays reachable.
    ckd_finish();
    const int64_t prompt_n = tb_last_prompt_n;
    std::vector<ConvCheckpoint>* from = nullptr;
    size_t at = 0;
    int64_t best = 0;
    if (!tb_sealed && tb_last_turn_at > 0 && (int64_t) tb_last_prefix.size() == prompt_n) {
        const auto consider = [&](std::vector<ConvCheckpoint>& v) {
            for (size_t i = 0; i < v.size(); ++i) {
                const int64_t len = (int64_t) v[i].ids.size();
                if (len > best && len < prompt_n && v[i].imgs.empty() &&
                    std::memcmp(v[i].ids.data(), tb_last_prefix.data(), (size_t) len * sizeof(int32_t)) == 0) {
                    best = len;
                    from = &v;
                    at = i;
                }
            }
        };
        consider(checks);
        if (!bs.empty() && !bs[0].active) consider(bs[0].checks);
    }
    if (from == nullptr) {
        tb_forget_body(true);
        answer(tb_fault ? "ERR TBSEAL: tb_forget_incomplete" : "TBSEALED 0");
        return true;
    }
    ConvCheckpoint keep = std::move((*from)[at]);
    from->erase(from->begin() + (std::ptrdiff_t) at);
    const uint64_t ck_bytes = keep.state_a.size() + keep.state_b.size() + keep.state_c.size() + keep.state_d.size() +
                              keep.state_e.size();
    (void) zero_checkpoints(checks);
    if (!bs.empty()) {
        BSlot& s0 = bs[0];
        (void) zero_checkpoints(s0.checks);
        s0.ids.clear();
        s0.imgs.clear();
        s0.cached = false;
        s0.partial = false;
        s0.partial_prompt.clear();
        s0.partial_imgs.clear();
        s0.idle_busy = busy_now();
    }
    live.clear();   // the reply's tokens: no request can continue them; their cells are rewritten by the next read
    live_imgs.clear();
    live_ok = false;
    checks.push_back(std::move(keep));
    ++tb_epoch;
    tb_sealed = true;
    tb_sealed_n = best;
    const int64_t reused = tb_last_reused;
    tb_last_turn_at = -1;
    std::string out;
    out.reserve(64 + (size_t) best * 8);
    std::snprintf(head, sizeof head, "TBSEALED %llu %lld %lld %lld %llu %llu ", (unsigned long long) tb_epoch,
                  (long long) best, (long long) prompt_n, (long long) reused, (unsigned long long) ck_bytes,
                  (unsigned long long) (ck_bytes + (uint64_t) slot_session(0).cells_bytes(best) +
                                        (uint64_t) best * sizeof(int32_t)));
    out = head;
    const std::vector<int32_t>& ids = checks.back().ids;
    for (size_t i = 0; i < ids.size(); ++i) {
        if (i) out += ',';
        out += std::to_string(ids[i]);
    }
    answer(out);
    return true;
}

}  // namespace basalt::program::serve
