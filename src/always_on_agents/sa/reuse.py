"""One lookup and two write attempts. Run with Python 3.12 or later."""

trace = []
saved = []


def lookup():
    trace.append("lookup")
    return "Article A"


def write(article):
    trace.append("write")
    if trace.count("write") == 1:
        raise TimeoutError("Stopped before saving")
    saved.append(article)


if __name__ == "__main__":
    result = lookup()
    try:
        write(result)
    except TimeoutError:
        write(result)
    assert trace == ["lookup", "write", "write"]
    assert saved == ["Article A"]
    print(trace, saved)
