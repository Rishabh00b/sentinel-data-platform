"""Measure sensitivity to the opening-balance equality feature on the same split."""
import json
import sys
from pathlib import Path
import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score
from scripts.history import features

def main(path):
    rng = np.random.default_rng(42)
    train, holdout = [], []
    for frame in pd.read_csv(path, chunksize=100000):
        sampled = (frame.step <= 400) & (frame.isFraud.eq(1) | (rng.random(len(frame)) < .02))
        for mask, destination in [(sampled, train),(frame.step > 500, holdout)]:
            if mask.any():
                part = frame.loc[mask]
                destination.append((np.delete(features(part),2,axis=1),part.isFraud.to_numpy()))
    def stack(parts):
        return tuple(np.concatenate(column) for column in zip(*parts))
    model = LogisticRegression(max_iter=500,random_state=42).fit(*stack(train))
    x,y = stack(holdout)
    result = dict(removed="amount == opening source balance",test_count=len(y),
                  average_precision=average_precision_score(y,model.predict_proba(x)[:,1]))
    Path("reports/ablation.json").write_text(json.dumps(result,indent=2))

if __name__ == "__main__":
    main(sys.argv[1])
