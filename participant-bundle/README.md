# Short Deck PLO5 Bot Tournament: Participant Bundle

Your bot is **one file, `agent.py`**. It is a complete FastAPI HTTP web server. You edit one marked section, and the tournament runs the file as-is.

## Files
| File | What it is |
|---|---|
| `agent.py` | **Your bot** with starter code. Your agent's file name **MUST BE** agent.py and it **MUST BE** in the root of your repo (i.e. don't move it) |
| `game.py` | The rules and game state (editing this has no effect on the evaluation platform's match referee's game). |
| `evaluator.py` | Cards and hand ranking helper tool (same as above, but its helpers are useful). |
| `judge_engine.py` | A local judge that referees a match between two running bots and prints the result. |
| `baseline-bots/` | Directory of dummy practice opponents, built from the same template as `agent.py`. |
| `test_agent.py` | Tests for your bot. Add your own at the bottom. |
| `requirements.txt` | Add all dependencies your bot requires here. Keep in mind that your Docker image will be built with this. Also must be in the root of your repo (don't move it). |
| `requirements-dev.txt` | Dependencies for local testing. |
| `.dockerignore` | The size of the Docker image of your agent is limited. Ignore files that your agent does not need. |

## 1. The game in one paragraph
The variant of poker that your agent must play is *Heads-Up Short Deck 5-card Pot-Limit Omaha*.

* Heads-up: 1v1 Poker against other Datathon participant agents in a tournament.
* Short Deck: 36-card deck (6 through A). Two short-deck rules: a **flush beats a full house**, and **three of a kind beats a straight**.
* 5-card Pot-Limit Omaha (PLO): Your hand is the best five cards made from **exactly 2** of your 5 hole (initially dealt) cards and **exactly 3** board/community cards. Every turn you choose one of four actions: `FOLD`, `CHECK_CALL`, `RAISE_HALF` (half pot) or `RAISE_POT` (full pot). Pot-Limit means your raise must be a function of the current pot.

Each player starts every hand with 80 chips (40 big blinds). The tournament will pit your agent against other Datathon participant submitted agents in a 1v1 format. The winner of a match will be determined after 2000 hands (1000 duplicate deals) between agents.

## 2. Set up
Your agent will initially require certain dependencies to run. Install them as such, you may need to open a venv.
```
pip install -r requirements-dev.txt
```

## 3. Write your bot
Open `agent.py` and edit:
1. `PARTICIPANT` and `AGENT_NAME` (your team and bot names).
2. The three functions between `YOUR CODE HERE` and `END OF YOUR CODE`:

| Function | When it runs | What to do |
|---|---|---|
| `new_half(config, memory)` | Start of each 1000-hand half | Set up anything you want to track |
| `choose_action(obs, memory)` | Every time it is your turn | Return one of `obs.legal_actions` |
| `on_hand_end(result, memory)` | After every hand | Optional: learn from the result |

`obs` holds everything you can see: your cards, the board, the pot, what you must call, the legal actions, and the action history. Every field is listed in the `choose_action` docstring.

Keep anything you want to remember in the `memory` dict. It is wiped at the start of each half. In the tournament, each half also runs in a **brand-new copy of your server**, so nothing at all carries over between halves. Locally, one process can play both halves and only `memory` is wiped (other global variables are **not**). Using `memory` makes your bot behave the same in both places.

## 4. Play a match
Use three terminals:
```
python agent.py                             # your bot, on port 5008
python baseline-bots/baseline_random.py     # an opponent, on port 5009
python judge_engine.py --deals 200          # the judge: both halves, 200 deals each (default 1000)
```
The judge prints a report that ends with `RESULT: AGENT1_WIN`, `RESULT: AGENT2_WIN` or `RESULT: CHOP`. If your bot crashes, the report shows your traceback.

Useful judge options:
- `--agent1 5008 --agent2 5009` picks the bots by port (or a full URL like `http://localhost:5008`).
- `--seed 7` uses different cards. The same seed always gives the same cards. The actual tournament uses a secret, randomly generated seed for every match.
- `--deals 1000` plays a full-length match (about 10 seconds with simple bots).
- `--json out.json --logs` saves the full result and every hand.

**Playing halves separately (exactly like the tournament).** Restart both bots between halves to match the tournament's fresh servers:
```
python judge_engine.py --half 1 --seed 7 --json h1.json   # agent1 in seat 0
# ...restart both bots...
python judge_engine.py --half 2 --seed 7 --json h2.json   # agent1 in seat 1
python judge_engine.py combine h1.json h2.json            # pair the halves -> verdict
```
A single half ends with `RESULT: HALF_DONE`. Its chip count is mostly card luck, so only the combined result decides the match.

## 5. Test and check your bot
First install the testing dependencies:
```
pip install -r requirements-dev.txt
```
Then check your bot for tournament compatibility:
```
python -m pytest -q
```
Keep in mind your bot also needs to build as a Docker image to work.

## 6. How a match is scored
- **Duplicate format:** a match is two halves of 1000 deals on the **same cards**. In half 1 you sit in one seat; in half 2 you sit in the other seat and get the cards your opponent had. This cancels most of the card luck. Look into duplicate dealing for more information.
- **Each half is played separately.** The tournament runs each half in its own fresh environment, with no shared storage and no network access. You can't use what you saw in one half (like your opponent's cards at showdown) in the other half.
- **Score:** your average result in big blinds per deal over both halves, with a 95% confidence interval.
- **Verdict:** you **win** (1 point) if the whole interval is above 0, **lose** (0 points) if it is below 0, and **chop** (0.5 points each) if it includes 0.

## 7. Rules your bot must follow
- **Time:** **8 seconds of thinking per half** (1000 hands), which is roughly 4–7 ms per decision on average. Network time doesn't count: the first 1 ms of every request is free. A single decision may take at most **1 second**. If your time runs out, your bot plays check-or-fold for the rest of the half.
- **Startup:** your server must be answering within **15 seconds** of starting. Do slow setup (like building lookup tables) at startup rather than during your first decision, but keep it under that limit. Your server starts once per half.
- **Errors:** crashing, returning something that is not an action, or making an illegal move each count as one error. After **5 errors in a half**, your bot is replaced by check-or-fold for the rest of that half.
- **Port:** the tournament sets the `PORT` environment variable. Keep the last lines of `agent.py` that read it, otherwise your agent's port is hardcoded and won't run on our evaluation pipeline.
- **Hand results arrive late:** to save time, the judge delivers finished hands together with your next decision request. `on_hand_end()` still runs once per hand, always before `choose_action()` sees the next hand.
- **Keep the server plumbing working.** If you change the routes or the reply format, the judge can't talk to your bot, and every failed call counts as an error.
- **No outside connections:** your bot has no network access during a match, and files it writes are thrown away after each half.
- **Libraries:** standard library plus FastAPI, unless the organizers say otherwise.
