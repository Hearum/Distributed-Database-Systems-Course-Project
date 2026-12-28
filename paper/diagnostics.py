"""Additional paper statistics. Run on the archived requests, no server needed."""
from collections import Counter, defaultdict
from math import ceil
from statistics import median, mean, quantiles
import json

from measurements import root, read, measured, new, old, keys


def network():
    by_case = defaultdict(dict)
    dirs = sorted({x['run_id'] for x in read(root/'query-network-local'/'comparison.csv')})
    for name in dirs:
        folder = root/name
        cfg = json.loads((folder/'config.json').read_text())
        bw = int(cfg['configs'][0]['bandwidth']/125000)
        assert all(not any(c[k] for k in ('intra', 'inter', 'redis')) for c in cfg['configs'])
        calls = defaultdict(list)
        for call in measured(folder/'node_calls.csv'):
            assert call['run_id'] == name and call['ok']=='True'
            calls[call['request_id']].append(call)
        for req in measured(folder/'requests.csv'):
            key = req['query'], bw, int(float(req['rtt_ms'])), req['strategy']
            trial = int(req['round'])
            assert req['run_id']==name and trial not in by_case[key]
            nodes = calls.pop(req['request_id'])
            assert all(int(c['round']) == trial and c['case_id']==req['case_id'] for c in nodes)
            row = {k:float(req[k]) for k in ('latency_ms','simulated_ms','planning_ms')}
            row['residual'] = row['latency_ms'] - row['simulated_ms']
            row['db'] = sum(float(c['db_ms']) for c in nodes)
            row['path'] = [(int(c['node']), c['tag'], int(c['sent']), int(c['received'])) for c in nodes]
            assert abs(sum(float(c['delay_ms']) for c in nodes)-row['simulated_ms'])<0.001
            assert sum(a+b for _,_,a,b in row['path']) == int(req['bytes'])
            by_case[key][trial]=row
        assert not calls
    assert set(by_case)==set(new)
    for trials in by_case.values():
        assert set(trials)==set(range(24)) and all(v['path']==trials[0]['path'] for v in trials.values())
    return by_case


def paired(raw):
    """Positive differences indicate the CBO request took longer."""
    out = {}
    for key in sorted(keys):
        a,b = (raw[(*key,name)] for name in ('cbo','rbo'))
        diffs = [a[i]['latency_ms']-b[i]['latency_ms'] for i in sorted(a)]
        summary = {name:{field: median(r[field] for r in rows.values())
                        for field in ('latency_ms','simulated_ms','residual','db')}
                   for name,rows in [('cbo',a), ('rbo',b)]}
        out[key] = dict(same_plan=new[(*key,'cbo')]['join']==new[(*key,'rbo')]['join'],
                        p50_diff=summary['cbo']['latency_ms']-summary['rbo']['latency_ms'],
                        quartiles=quantiles(diffs,n=4,method='inclusive'),
                        slower=sum(v>0 for v in diffs), diff=diffs, timing=summary)
    return out


def concurrent_tail():
    data=measured(root/'20261226T142251Z-2bb852b9'/'requests.csv')
    result={}
    for name in ('serial','parallel','parallel_redis'):
        rows=[r for r in data if r['case_id']==name]
        assert len(rows)==6144 and all(x['ok']=='True' for x in rows)
        t=sorted(float(x['latency_ms']) for x in rows)
        slow=[x for x in rows if float(x['latency_ms'])>100]
        slow_ms=sum(float(x['latency_ms']) for x in slow)
        result[name]=dict(mean=mean(t),mean_lock=mean(float(x['lock_ms']) for x in rows),
                          p99=t[ceil(.99*len(t))-1],p999=t[ceil(.999*len(t))-1],
                          slow_per_round=Counter(x['round'] for x in slow),
                          time_share=100*slow_ms/sum(t),
                          lock_share=100*sum(float(x['lock_ms']) for x in slow)/slow_ms if slow else None)
    return result


def compute(verbose=False):
    data=network()
    paired_rows=paired(data)
    tails=concurrent_tail()
    same=[x['p50_diff'] for x in paired_rows.values() if x['same_plan']]
    different=[x['p50_diff'] for x in paired_rows.values() if not x['same_plan']]
    assert len(same)==20 and len(different)==10
    assert sum(x<0 for x in different)==8
    assert sorted(tails['serial']['slow_per_round'].values())==[3]*6
    unchanged=[(*k,'cbo') for k in keys if new[(*k,'cbo')]['join']==old[(*k,'cbo')]['join']]
    drops=[100*(1-new[k]['p50']/old[k]['p50']) for k in unchanged]
    assert len(drops)==26 and sum(x>0 for x in drops)==23 and round(median(drops),1)==38.1
    assert round(tails['serial']['time_share'],2)==58.02 and round(tails['serial']['lock_share'],2)==99.80
    assert round(median(map(abs,same)),2)==1.41 and round(median(map(abs,different)),2)==19.52
    assert sum(x<0 for x in same)==7
    if verbose:
        print('Unchanged plans between sweeps, lower P50, median decline (%):',
              len(drops), sum(x>0 for x in drops), median(drops))
    export={}
    for label,rtt in [('Ten',10),('Twenty',20),('Fifty',50)]:
        case=paired_rows['day',1000,rtt]
        export['diff'+label]=' '.join(f'({i},{v:.6f})' for i,v in enumerate(case['diff'],1))
        export['delta'+label]=f"{case['quartiles'][1]:.2f}"
        export['slow'+label]=str(case['slower'])
        if verbose: print('day, 1000 Mbps, RTT',rtt,'ms', {k:v for k,v in case.items() if k!='diff'})
    for label,name in [('serial','serial'),('parallel','parallel'),('warm','parallel_redis')]:
        for field,suffix in [('mean','Mean'),('mean_lock','Lock'),('p99','Pnine'),('p999','Ptail')]:
            export[label+suffix]=f"{tails[name][field]:.3f}"
    if verbose:
        for k in [('user',100,20),('day',100,20),('day',1000,10)]:
            for plan in ('baseline','rbo','cbo'):
                print(k,plan,data[(*k,plan)][0]['path'])
            print('CBO vs RBO:',{n:v for n,v in paired_rows[k].items() if n!='diff'})
        print('Same plan / different plan. Counts, lower CBO P50, median absolute P50 gap, min and max gaps.')
        for items in (same,different):
            print(len(items),sum(x<0 for x in items),median(map(abs,items)),min(items),max(items))
        print('Conditions with a different CBO plan between runs:',
              [k for k in sorted(keys) if new[(*k,'cbo')]['join']!=old[(*k,'cbo')]['join']])
        print('Concurrency measurements:',tails)
    return export


if __name__=='__main__':
    compute(True)
