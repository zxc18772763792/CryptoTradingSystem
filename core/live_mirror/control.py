class ControlError(ValueError):
    status = 403
    detail = {}

def request(*args, **kwargs):
    raise ControlError("Live mirroring is disabled")

update = request
