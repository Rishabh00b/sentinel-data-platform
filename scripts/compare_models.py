"""Compare offline classifiers with the same temporal splits and feature sets."""
import argparse
import json
from pathlib import Path
from time import perf_counter

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, confusion_matrix, precision_recall_curve

from scripts.history import features

def splits(path):
    rng = np.random.default_rng(42)
    parts = [[], [], []]
    for frame in pd.read_csv(path, chunksize=100_000):
        early = (frame.step <= 400) & (frame.isFraud.eq(1) | (rng.random(len(frame)) < .02))
        for mask, items in zip((early, frame.step.between(401,500), frame.step > 500), parts):
            rows = frame.loc[mask]
            if len(rows):
                items.append((features(rows),rows.isFraud.to_numpy()))
    return [tuple(np.concatenate(column) for column in zip(*items)) for items in parts]

def evaluate(model, data):
    train, validate, test = data
    start = perf_counter()
    model.fit(*train)
    fit_seconds = perf_counter() - start
    x,y = validate
    p,r,t = precision_recall_curve(y,model.predict_proba(x)[:,1])
    threshold = float(t[np.argmax((2*p*r / np.maximum(p+r,1e-15))[:-1])])
    x,y = test
    scores = model.predict_proba(x)[:,1]
    tn,fp,fn,tp = map(int,confusion_matrix(y,scores >= threshold,labels=[0,1]).ravel())
    return dict(threshold=threshold, average_precision=average_precision_score(y,scores),
                true_positives=tp,false_positives=fp,true_negatives=tn,false_negatives=fn,
                precision=tp/max(1,tp+fp),recall=tp/max(1,tp+fn),f1=2*tp/max(1,2*tp+fp+fn),
                false_positive_rate=fp/max(1,fp+tn),fit_seconds=fit_seconds)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("archive")
    parser.add_argument("--xgboost",action="store_true")
    args = parser.parse_args()
    model_factories = {
        "logistic_regression": lambda: LogisticRegression(max_iter=500,random_state=42),
        "random_forest": lambda: RandomForestClassifier(n_estimators=80,max_depth=10,
                                                        n_jobs=2,random_state=42),
    }
    if args.xgboost:
        from xgboost import XGBClassifier
        model_factories["xgboost"] = lambda: XGBClassifier(n_estimators=120,max_depth=4,
                                                          n_jobs=2,random_state=42)
    recorded = splits(args.archive)
    report = {"split_sizes":[len(y) for _,y in recorded],"models":{}}
    for label,data in {"all_features":recorded,
                       "without_balance_equality":[(np.delete(x,2,axis=1),y) for x,y in recorded]}.items():
        report["models"][label] = {name:evaluate(make(),data) for name,make in model_factories.items()}
    Path("reports/model_comparison.json").write_text(json.dumps(report,indent=2)+"\n")

if __name__ == "__main__":
    main()
