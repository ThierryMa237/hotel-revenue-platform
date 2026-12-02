up:
	docker compose up -d
down:
	docker compose down
ps:
	docker compose ps
logs:
	docker compose logs -f
topic:
	docker compose exec redpanda rpk topic create bookings -p 3