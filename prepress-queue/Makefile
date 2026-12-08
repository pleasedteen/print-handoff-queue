.PHONY: test unit e2e start stop receivers samples clean

test:
	./run_all.sh

unit:
	python3 -m unittest discover -s tests -v

e2e:
	python3 -I -u scripts/run_e2e.py

start:
	./start_local.sh

stop:
	./stop_local.sh

samples:
	python3 simulate_jobs.py

clean:
	rm -rf .runtime data
