import argparse, json, sys
from .errors import SourceError, QualityGateError
from .pipeline import run

def main(argv=None):
    p=argparse.ArgumentParser(prog="operations-cost-intelligence")
    p.add_argument("--days",type=int,default=14)
    p.add_argument("--out",default="outputs")
    args=p.parse_args(argv)
    if not 1<=args.days<=30:
        print("error: --days must be between 1 and 30",file=sys.stderr); return 2
    try:
        summary=run(out_dir=args.out,days=args.days)
    except (SourceError,QualityGateError) as exc:
        print(f"error: {exc}",file=sys.stderr); return 1
    print(json.dumps(summary,indent=2,default=str)); return 0

if __name__=="__main__": raise SystemExit(main())
