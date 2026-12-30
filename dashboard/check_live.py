from datetime import datetime, timedelta
from dashboard.consumer import metrics


def test_stream_window():
    now = datetime(2026, 10, 4, 15, 0)
    play = dict(user_id='u',content_id='a')
    ad = dict(user_id='u',campaign_id='c',cpm_inr=200)
    events = [(now,play)]*2 + [(now,ad)]*3 + [(now-timedelta(seconds=60),play)]
    row = metrics(events,{'a':'Title'},{'c':2},now,3)
    assert row['users']==1 and row['top']==[('Title',2)]
    assert row['events']==5 and row['spend']==0.6 and row['lag']==3
    assert row['alerts']==[('c',1)]

if __name__ == "__main__":
    test_stream_window()
    print("Live window checks passed")
