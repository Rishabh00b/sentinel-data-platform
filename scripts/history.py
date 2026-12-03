"""Train on early steps, select threshold on middle steps, evaluate later steps."""
import sys
import json
from collections import Counter
from pathlib import Path

import pandas as pd
import numpy as np
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import precision_recall_curve, average_precision_score, confusion_matrix

def features(frame):
    amount = frame.amount
    old = frame.oldbalanceOrg
    return np.column_stack([np.log1p(amount), np.log1p(old), amount.eq(old),
                            frame.type.eq("TRANSFER"), frame.type.eq("CASH_OUT"),
                            np.log1p(frame.oldbalanceDest)])

def main(path):
    rng = np.random.default_rng(42)
    missing, labels, kinds = Counter(), Counter(), Counter()
    splits = [[], [], []]
    for frame in pd.read_csv(path, chunksize=100000):
        missing.update(frame.isna().sum().to_dict())
        labels.update(frame.isFraud)
        kinds.update(frame.type)
        for index, mask in enumerate([frame.step <= 400, frame.step.between(401, 500), frame.step > 500]):
            if index == 0:
                mask &= (frame.isFraud == 1) | (rng.random(len(frame)) < 0.02)
            part = frame.loc[mask]
            if len(part):
                splits[index].append((features(part), part.isFraud.to_numpy()))
    data = [(np.concatenate([x for x,y in split]), np.concatenate([y for x,y in split])) for split in splits]
    model = LogisticRegression(max_iter=500, random_state=42).fit(*data[0])
    x,y = data[1]
    p,r,t = precision_recall_curve(y, model.predict_proba(x)[:,1])
    threshold = t[np.argmax((2*p*r / np.maximum(p+r,1e-15))[:-1])]
    x,y = data[2]
    scores = model.predict_proba(x)[:,1]
    tn,fp,fn,tp = map(int, confusion_matrix(y,scores >= threshold).ravel())
    report = dict(rows=sum(labels.values()), schema=frame.dtypes.astype(str).to_dict(), missing=missing,
                  classes=labels, types=kinds, split_sizes=[len(y) for _,y in data], threshold=threshold,
                  tn=tn,fp=fp,fn=fn,tp=tp, precision=tp/(tp+fp),recall=tp/(tp+fn),
                  f1=2*tp/(2*tp+fp+fn),fpr=fp/(fp+tn),average_precision=average_precision_score(y,scores))
    Path('reports').mkdir(exist_ok=True)
    Path('reports/history.json').write_text(json.dumps(report,indent=2))
    Path('reports/model.json').write_text(json.dumps(dict(coef=model.coef_[0].tolist(),intercept=model.intercept_[0],threshold=threshold),indent=2))

if __name__ == '__main__':
    main(sys.argv[1])
