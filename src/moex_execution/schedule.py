"""Primitive schedule spans; no account actions or disposition decisions."""


def scheduled_eligible(span):
    return span['eligible'] and span['state']!='ambiguous' and span['tradingDate'] is not None and span['blockStart'] is not None


def normalized(segments):
    result=[]
    for source in segments:
        span={k:v for k,v in source.items() if not k.startswith('_')}
        prior=result[-1] if result else None
        same=prior is not None and prior['end']==span['start'] and (
            prior['state']==span['state']=='closed' or
            all(prior[k]==span[k] for k in ('state','eligible','tradingDate','blockStart')))
        if same:prior['end']=span['end']
        else:result.append(span)
    return result


def append_coverage(facts,fact):
    """Equivalent elapsed facts do not expose incidental traversal boundaries."""
    if facts and facts[-1]['end']==fact['start'] and all(facts[-1][k]==v for k,v in fact.items() if k not in ('start','end')):
        facts[-1]['end']=fact['end']
    else:facts.append(fact)
