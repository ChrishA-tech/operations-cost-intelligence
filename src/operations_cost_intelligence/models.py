import math

def mae(pairs): return sum(abs(a-p) for a,p in pairs)/len(pairs) if pairs else float("nan")
def rmse(pairs): return math.sqrt(sum((a-p)**2 for a,p in pairs)/len(pairs)) if pairs else float("nan")

def seasonal_naive_backtest(values, season=48, horizon=48):
    """Expanding one-day-ahead seasonal naive: predict t with t-season."""
    pairs=[(values[t], values[t-season]) for t in range(season, len(values)) if values[t] is not None and values[t-season] is not None]
    return {"n":len(pairs),"mae":mae(pairs),"rmse":rmse(pairs),
            "bias":sum(p-a for a,p in pairs)/len(pairs) if pairs else float("nan")}

def moving_average_backtest(values, window=48):
    pairs=[]
    for t in range(window,len(values)):
        hist=[v for v in values[t-window:t] if v is not None]
        if values[t] is not None and hist: pairs.append((values[t],sum(hist)/len(hist)))
    return {"n":len(pairs),"mae":mae(pairs),"rmse":rmse(pairs),
            "bias":sum(p-a for a,p in pairs)/len(pairs) if pairs else float("nan")}

def anomaly_flags(values, threshold=3.0):
    clean=[v for v in values if v is not None]
    if len(clean)<10: return []
    mean=sum(clean)/len(clean)
    sd=math.sqrt(sum((v-mean)**2 for v in clean)/len(clean)) or 1.0
    return [{"index":i,"value":v,"z_score":round((v-mean)/sd,3)}
            for i,v in enumerate(values) if v is not None and abs((v-mean)/sd)>=threshold]

def _sigmoid(x): return 1/(1+math.exp(-max(-30,min(30,x))))

def logistic_propensity(features, labels, epochs=400, lr=0.1):
    """Propensity-style logistic model by gradient descent, stdlib only."""
    if not features or len(features)!=len(labels): raise ValueError("features/labels mismatch")
    cols=list(zip(*features)); means=[sum(c)/len(c) for c in cols]
    sds=[math.sqrt(sum((v-m)**2 for v in c)/len(c)) or 1.0 for c,m in zip(cols,means)]
    X=[[(v-means[j])/sds[j] for j,v in enumerate(row)] for row in features]
    w=[0.0]*len(means); b=0.0
    for _ in range(epochs):
        gw=[0.0]*len(w); gb=0.0
        for row,y in zip(X,labels):
            p=_sigmoid(sum(wi*xi for wi,xi in zip(w,row))+b); err=p-y
            for j in range(len(w)): gw[j]+=err*row[j]
            gb+=err
        for j in range(len(w)): w[j]-=lr*gw[j]/len(X)
        b-=lr*gb/len(X)
    scores=[_sigmoid(sum(wi*xi for wi,xi in zip(w,row))+b) for row in X]
    return {"weights":w,"intercept":b,"means":means,"sds":sds,"scores":scores,"auc":auc(scores,labels)}

def auc(scores, labels):
    pos=[s for s,y in zip(scores,labels) if y==1]; neg=[s for s,y in zip(scores,labels) if y==0]
    if not pos or not neg: return float("nan")
    wins=sum(1.0 if p>n else 0.5 if p==n else 0.0 for p in pos for n in neg)
    return wins/(len(pos)*len(neg))
