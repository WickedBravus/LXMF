import RNS
import RNS.Stamps

import os
import time
import math
import itertools
import multiprocessing

from RNS.Stamps import stamp_workblock
from RNS.Stamps import stamp_valid
from RNS.Stamps import stamp_value
from RNS.Stamps import cancel_work

# LXMF-specific stamp parameters
WORKBLOCK_EXPAND_ROUNDS                = 0
WORKBLOCK_EXPAND_ROUNDS_PN             = 0
WORKBLOCK_EXPAND_ROUNDS_PEERING        = 0
WORKBLOCK_EXPAND_ROUNDS_LEGACY         = 3000
WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY      = 1000
WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY = 25
STAMP_SIZE                             = RNS.Identity.HASHLENGTH//8
PN_VALIDATION_POOL_MIN_SIZE            = 256
PN_VALIDATION_CHUNK_SIZE               = 64

# Wrapper that forces the LXMF-specific stamp size
def generate_stamp(message_id, stamp_cost, expand_rounds=WORKBLOCK_EXPAND_ROUNDS, no_expand=False):
    return RNS.Stamps.generate_stamp(message_id, stamp_cost, expand_rounds=expand_rounds, no_expand=no_expand, size=STAMP_SIZE)

def validate_peering_key(peering_id, peering_key, target_cost):
    # Transitory mechanism, check non-expanded workblock validity first. ##
    workblock_ne = stamp_workblock(peering_id, no_expand=True)            #
    if stamp_valid(peering_key, target_cost, workblock_ne): return True   #
    #######################################################################

    workblock = stamp_workblock(peering_id, expand_rounds=WORKBLOCK_EXPAND_ROUNDS_PEERING_LEGACY)
    if not stamp_valid(peering_key, target_cost, workblock): return False
    else: return True

def validate_pn_stamp(transient_data, target_cost):
    from .LXMessage import LXMessage
    if len(transient_data) <= LXMessage.LXMF_OVERHEAD+STAMP_SIZE: return None, None, None, None
    else:
        lxm_data     = transient_data[:-STAMP_SIZE]
        stamp        = transient_data[-STAMP_SIZE:]
        transient_id = RNS.Identity.full_hash(lxm_data)

        # Transitory mechanism, check non-expanded workblock validity first. ##
        workblock_ne = stamp_workblock(transient_id, no_expand=True)          #
        if stamp_valid(stamp, target_cost, workblock_ne):                     #
            value = stamp_value(workblock_ne, stamp)                          #
            return transient_id, lxm_data, value, stamp                       #
        #######################################################################
        
        workblock = stamp_workblock(transient_id, expand_rounds=WORKBLOCK_EXPAND_ROUNDS_PN_LEGACY)
        if not stamp_valid(stamp, target_cost, workblock): return None, None, None, None
        else:
            value = stamp_value(workblock, stamp)
            return transient_id, lxm_data, value, stamp

def _transient_id_for_pn_data(transient_data):
    from .LXMessage import LXMessage
    if isinstance(transient_data, (bytes, bytearray)) and len(transient_data) > LXMessage.LXMF_OVERHEAD+STAMP_SIZE:
        return RNS.Identity.full_hash(bytes(transient_data[:-STAMP_SIZE]))
    return None

def validate_pn_stamps_job_simple(transient_list, target_cost, max_consecutive_invalid=None, return_invalid_ids=False):
    validated_messages = []
    invalid_transient_ids = []
    consecutive_invalid = 0
    for transient_data in transient_list:
        transient_id, lxm_data, value, stamp_data = validate_pn_stamp(transient_data, target_cost)
        if transient_id:
            consecutive_invalid = 0
            validated_messages.append([transient_id, lxm_data, value, stamp_data])
        else:
            consecutive_invalid += 1
            if return_invalid_ids:
                inv_id = _transient_id_for_pn_data(transient_data)
                if inv_id is not None: invalid_transient_ids.append(inv_id)
            if max_consecutive_invalid is not None and consecutive_invalid >= max_consecutive_invalid:
                RNS.log(f"Aborting sequential PN stamp validation after {consecutive_invalid} consecutive invalid stamps", RNS.LOG_WARNING)
                break

    if return_invalid_ids: return validated_messages, invalid_transient_ids
    return validated_messages

def validate_pn_stamps_job_multip(transient_list, target_cost, max_consecutive_invalid=None, return_invalid_ids=False):
    cores      = multiprocessing.cpu_count()
    pool_count = min(cores, math.ceil(len(transient_list) / PN_VALIDATION_POOL_MIN_SIZE))
        
    RNS.log(f"Validating {len(transient_list)} stamps using {pool_count} processes...", RNS.LOG_VERBOSE)
    validated_messages = []
    invalid_transient_ids = []
    consecutive_invalid = 0
    abort_streak = 0
    aborted = False
    chunk_size = PN_VALIDATION_CHUNK_SIZE

    with multiprocessing.get_context("spawn").Pool(pool_count) as p:
        for offset in range(0, len(transient_list), chunk_size):
            chunk = transient_list[offset:offset+chunk_size]
            chunk_entries = p.starmap(validate_pn_stamp, zip(chunk, itertools.repeat(target_cost)))
            for transient_data, entry in zip(chunk, chunk_entries):
                if entry[0] != None:
                    consecutive_invalid = 0
                    validated_messages.append(entry)
                else:
                    consecutive_invalid += 1
                    if return_invalid_ids:
                        inv_id = _transient_id_for_pn_data(transient_data)
                        if inv_id is not None: invalid_transient_ids.append(inv_id)
                    if max_consecutive_invalid is not None and consecutive_invalid >= max_consecutive_invalid:
                        aborted = True
                        if consecutive_invalid > abort_streak: abort_streak = consecutive_invalid
            if aborted:
                RNS.log(f"Aborting pooled PN stamp validation after {abort_streak} consecutive invalid stamps (checked {offset+len(chunk)}/{len(transient_list)})", RNS.LOG_WARNING)
                break
    
    RNS.log(f"Validation pool completed for {len(transient_list)} stamps", RNS.LOG_VERBOSE)

    if return_invalid_ids: return validated_messages, invalid_transient_ids
    return validated_messages

def validate_pn_stamps(transient_list, target_cost, max_consecutive_invalid=None, return_invalid_ids=False):
    non_mp_platform = RNS.vendor.platformutils.is_android()
    if len(transient_list) <= PN_VALIDATION_POOL_MIN_SIZE or non_mp_platform:
        return validate_pn_stamps_job_simple(transient_list, target_cost, max_consecutive_invalid=max_consecutive_invalid, return_invalid_ids=return_invalid_ids)
    else:
        return validate_pn_stamps_job_multip(transient_list, target_cost, max_consecutive_invalid=max_consecutive_invalid, return_invalid_ids=return_invalid_ids)

if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        RNS.log("No cost argument provided", RNS.LOG_ERROR)
        exit(1)
    else:
        try: cost = int(sys.argv[1])
        except Exception as e:
            RNS.log(f"Invalid cost argument provided: {e}", RNS.LOG_ERROR)
            exit(1)

        rounds = 1
        if len(sys.argv) > 2:
            try: rounds = int(sys.argv[2])
            except Exception as e:
                RNS.log(f"Invalid rounds argument provided: {e}", RNS.LOG_ERROR)
                exit(1)

    RNS.loglevel = RNS.LOG_DEBUG
    
    for i in range(rounds):
        RNS.log("", RNS.LOG_DEBUG)
        RNS.log(f"Round {i+1} of {rounds}", RNS.LOG_DEBUG)

        RNS.log("Testing LXMF stamp generation", RNS.LOG_DEBUG)
        message_id = os.urandom(32)
        generate_stamp(message_id, cost)

        RNS.log("", RNS.LOG_DEBUG)
        RNS.log("Testing propagation stamp generation", RNS.LOG_DEBUG)
        message_id = os.urandom(32)
        generate_stamp(message_id, cost, expand_rounds=WORKBLOCK_EXPAND_ROUNDS_PN)

        RNS.log("", RNS.LOG_DEBUG)
        RNS.log("Testing peering key generation", RNS.LOG_DEBUG)
        message_id = os.urandom(32)
        generate_stamp(message_id, cost, expand_rounds=WORKBLOCK_EXPAND_ROUNDS_PEERING)

        RNS.log("", RNS.LOG_DEBUG)
        RNS.log("Testing non-expanded workblock generation", RNS.LOG_DEBUG)
        message_id = os.urandom(32)
        generate_stamp(message_id, cost, expand_rounds=0)

        # transient_list = []
        # st = time.time(); count = 10000
        # for i in range(count): transient_list.append(os.urandom(256))
        # validate_pn_stamps(transient_list, 5)
        # dt = time.time()-st; mps = count/dt
        # RNS.log(f"Validated {count} PN stamps in {RNS.prettytime(dt)}, {round(mps,1)} m/s", RNS.LOG_DEBUG)
