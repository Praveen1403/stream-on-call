up:
	docker compose up -d --build

down:
	docker compose down -v

test:
	uv run python -m unittest discover -s tests

# reads the system with the local model, proposes one action and asks you first
diagnose:
	@uv run python -m oncall.agent $(SINCE)

incidents:
	uv run python bench/inject.py all

score:
	uv run python bench/score.py $(AGENT)

resume:
	uv run python bench/score.py $(AGENT) resume

fixes:
	uv run python bench/score.py fixes
