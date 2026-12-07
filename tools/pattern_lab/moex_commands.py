"""Explicit MOEX acquisition and offline maintenance CLI; no default download."""
import json
import sys


def register(commands):
    parser = commands.add_parser('moex-data', help='Explicit MOEX RFUD collection and offline recovery.')
    actions = parser.add_subparsers(dest='moex_action', required=True)
    for action in ('catalogue', 'collect', 'update', 'verify', 'recover', 'abort'):
        command = actions.add_parser(action)
        command.add_argument('--output-root' if action == 'catalogue' else '--data-root', required=True)
        if action in ('catalogue', 'collect', 'update'):
            command.add_argument('--request', required=True)


def run(args):
    from data_provider import moex_collect, moex_update
    from data_provider.errors import BusyError, PendingError, DataProviderError
    try:
        action = args.moex_action
        if action in ('catalogue', 'collect', 'update'):
            root = args.output_root if action == 'catalogue' else args.data_root
            result = getattr(moex_collect, action)(args.request, root,
                progress=lambda text: print(text, file=sys.stderr, flush=True))
        else:
            result = getattr(moex_update, action)(args.data_root)
        code = int(result['coverage'] == 'incomplete' or result['references'] == 'incomplete')
    except (Exception, KeyboardInterrupt) as exc:
        code = 130 if isinstance(exc, KeyboardInterrupt) else 3 if isinstance(exc, BusyError) else 4 if isinstance(exc, PendingError) else 2
        result = dict(integrity='unverified', coverage='unverified', references='unverified', noOp=False,
            errorCode=exc.error_code if isinstance(exc, DataProviderError) else type(exc).__name__, error=str(exc))
        if getattr(exc,'__notes__',None):result['notes']=exc.__notes__
        print(f'MOEX: {result["errorCode"]}: {exc}', file=sys.stderr, flush=True)
    print(json.dumps(result, sort_keys=True, allow_nan=False))
    return code
