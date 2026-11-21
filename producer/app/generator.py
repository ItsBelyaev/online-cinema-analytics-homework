import random
from datetime import datetime, time, timedelta, timezone
from uuid import uuid4

from .kafka import MovieEventProducer
from .models import DeviceType, EventType, MovieEvent


def generate_events(producer: MovieEventProducer, users: int, days: int) -> int:
    """Creates ordered viewing sessions and repeat visits for retention metrics."""
    published = 0
    today = datetime.now(timezone.utc).date()
    devices = list(DeviceType)

    for user_number in range(users):
        user_id = f"user-{user_number + 1:03d}"
        cohort_offset = user_number % max(1, days)
        cohort_date = today - timedelta(days=cohort_offset)
        activity_offsets = {0}
        if cohort_offset >= 1 and user_number % 2 == 0:
            activity_offsets.add(1)
        if cohort_offset >= 7 and user_number % 3 == 0:
            activity_offsets.add(7)

        for activity_offset in sorted(activity_offsets):
            activity_date = cohort_date + timedelta(days=activity_offset)
            if activity_date > today:
                continue
            session_id = str(uuid4())
            movie_id = f"movie-{(user_number + activity_offset) % 8 + 1:02d}"
            device = random.choice(devices)
            started_at = datetime.combine(activity_date, time(hour=18), tzinfo=timezone.utc)
            duration = 900 + (user_number % 6) * 300
            if user_number % 4 == 0:
                producer.publish(
                    MovieEvent(
                        user_id=user_id,
                        movie_id=movie_id,
                        event_type=EventType.SEARCHED,
                        timestamp=started_at - timedelta(minutes=2),
                        device_type=device,
                        session_id=session_id,
                        progress_seconds=0,
                    )
                )
                published += 1

            sequence = [
                (EventType.VIEW_STARTED, 0, 0),
                (EventType.VIEW_PAUSED, duration // 3, 5),
                (EventType.VIEW_RESUMED, duration // 2, 7),
                (EventType.VIEW_FINISHED, duration, 20),
            ]
            if user_number % 5 == 0:
                sequence = sequence[:-1]
            for event_type, progress, minute_offset in sequence:
                producer.publish(
                    MovieEvent(
                        user_id=user_id,
                        movie_id=movie_id,
                        event_type=event_type,
                        timestamp=started_at + timedelta(minutes=minute_offset),
                        device_type=device,
                        session_id=session_id,
                        progress_seconds=progress,
                    )
                )
                published += 1

            if user_number % 3 == 0 and user_number % 5 != 0:
                producer.publish(
                    MovieEvent(
                        user_id=user_id,
                        movie_id=movie_id,
                        event_type=EventType.LIKED,
                        timestamp=started_at + timedelta(minutes=21),
                        device_type=device,
                        session_id=session_id,
                        progress_seconds=duration,
                    )
                )
                published += 1

    return published
