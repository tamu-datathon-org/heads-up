# Short Deck PLO5 Bot Tournament: Participant Bundle

Your bot is **one file, `agent.py`**. It is a complete FastAPI HTTP web server. You edit one marked section, and the tournament runs the file as-is.

## Files
| File | What it is |
|---|---|
| `agent.py` | **Your bot.** Starter code; edit the `YOUR CODE HERE` section. |
| `game.py` | The rules and game state (editing this has no effect on the evaluation platform's match referee's game). |
| `evaluator.py` | Cards and hand ranking (same as above, but its helpers are useful). |
| `judge_engine.py` | Plays a local match between two running bots and prints the result. |
| `baseline-bots/` | Directory of practice opponents, built from the same template as `agent.py`. |
| `tests/test_agent.py` | Tests for your bot. Add your own at the bottom. |
| `requirements.txt` | Add all dependencies your bot requires here. Keep in mind that your Docker image will be built with this. |
| `requirements-dev.txt` | Dependencies for local testing. |
## TODO: add sample Dockerfile, .gitignore, .dockerignore, and agent tester

## 1. The game in one paragraph
Heads-Up (title drop :O) Short Deck 5-card Pot-Limit Omaha with a 36-card deck (6 through A).
Each player starts every hand with 80 chips (40 big blinds). Your hand is the best five cards made from **exactly 2** of your 5 hole cards and **exactly 3** board/community cards. Two short-deck rules: a **flush beats a full house**, and **three of a kind beats a straight**. Every turn you choose one of four actions: `FOLD`, `CHECK_CALL`, `RAISE_HALF` (half pot) or `RAISE_POT` (full pot).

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

`obs` holds everything you can see: your cards, the board, the pot, what you must call, the legal actions, and the action history. Every field is listed in the `choose_action` docstring. Keep anything you want to remember in the `memory` dict. It is wiped at the start of each half, and other global variables are **not** reset.

## 4. Play a match
Use three terminals:
```
python agent.py                                    # your bot, on port 5008
python baseline-bots/baseline_random.py  # an opponent, on port 5009
python judge_engine.py --deals 200                 # the judge
```
The judge prints a report that ends with `RESULT: AGENT1_WIN`, `RESULT: AGENT2_WIN` or `RESULT: CHOP`. If your bot crashes, the report shows your traceback.

Useful judge options:
- `--agent1 5008 --agent2 5009` picks the bots by port (or a full URL like `http://localhost:5008`).
- `--seed 7` uses different cards. The same seed always gives the same cards.
- `--deals 1000` plays a full-length match (about 10 seconds with simple bots).
- `--json out.json --logs` saves the full result and every hand.

## 5. Test and check your bot
```
TODO, create bot checker
```

## 6. How a match is scored
- **Duplicate format:** you play 1000 deals, then the same 1000 deals again with the seats swapped. This cancels most of the card luck, as an agent and its opponent will also play a match with swapped hands. Look into duplicate dealing for more information.
- **Score:** your average result in big blinds per deal, with a 95% confidence interval.
- **Verdict:** you **win** (1 point) if the whole interval is above 0, **lose** (0 points) if it is below 0, and **chop** (0.5 points each) if it includes 0.

## 7. Rules your bot must follow
- **Time:** **8 seconds of thinking per half** (1000 hands), which is roughly 4–7 ms per decision on average. Network time doesn't count: the first 1 ms of every request is free. A single decision may take at most **1 second**. If your time runs out, your bot plays check-or-fold for the rest of the half.
- **Startup:** your server must be answering within **15 seconds** of starting. Do slow setup (like building lookup tables) at startup rather than during your first decision, but keep it under that limit.
- **Errors:** crashing, returning something that is not an action, or making an illegal move each count as one error. After **5 errors in a half**, your bot is replaced by check-or-fold for the rest of that half.
- **Port:** the tournament sets the `PORT` environment variable. Keep the last lines of `agent.py` that read it, otherwise your agent's port is hardcoded and won't run on our evaluation pipeline.
- **Hand results arrive late:** to save time, the judge delivers finished hands together with your next decision request. `on_hand_end()` still runs once per hand, always before `choose_action()` sees the next hand.
- **Keep the server plumbing working.** If you change the routes or the reply format, the judge can't talk to your bot, and every failed call counts as an error.
- **Libraries:** standard library plus FastAPI, unless the organizers say otherwise.
