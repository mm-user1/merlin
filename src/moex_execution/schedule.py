"""Primitive schedule spans; no account actions or disposition decisions."""
from .contracts import STEP


def encounters(frame,start,end):
    """Structural support checks inside one frame's effective lifetime."""
    values={start}
    for span in frame['segments']:
        for endpoint in (span['start'],span['end']):values.update((endpoint,endpoint//STEP*STEP))
    return {t for t in values if start<=t<end}


def scheduled_eligible(span):
    return span['eligible'] and span['state']!='ambiguous' and span['tradingDate'] is not None and span['blockStart'] is not None


def normalized(segments):
    result=[]
    for source in segments:
        span={k:v for k,v in source.items() if not k.startswith('_')}
        prior=result[-1] if result else None
        same=prior is not None and prior['end']==span['start'] and all(prior[k]==span[k] for k in ('state','eligible','tradingDate','blockStart'))
        if same:prior['end']=span['end']
        else:result.append(span)
    return result


def scheduled_runs(segments):
    """Coalesce compatible eligible geometry without changing support evidence."""
    result=[]
    for source in segments:
        span=dict(source);prior=result[-1] if result else None
        if (prior is not None and prior['end']==span['start'] and scheduled_eligible(prior)
                and scheduled_eligible(span) and all(prior[k]==span[k] for k in ('tradingDate','blockStart'))):
            prior['end']=span['end']
        else:result.append(span)
    return result


def append_coverage(facts,fact):
    """Equivalent elapsed facts do not expose incidental traversal boundaries."""
    if facts and facts[-1]['end']==fact['start'] and all(facts[-1][k]==v for k,v in fact.items() if k not in ('start','end')):
        facts[-1]['end']=fact['end']
    else:facts.append(fact)
