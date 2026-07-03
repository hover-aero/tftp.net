using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.IO;

namespace Tftp.Net.Transfer.States
{
    class Receiving : StateThatExpectsMessagesFromDefaultEndPoint
    {
        private ushort lastBlockNumber = 0;
        private ushort nextBlockNumber = 1;
        private long bytesReceived = 0;
        private int windowPacketsReceived = 0;

        public override void OnData(Data command)
        {
            if (command.BlockNumber == nextBlockNumber)
            {
                //We received a new block of data
                Context.InputOutputStream.Write(command.Bytes, 0, command.Bytes.Length);

                bool isFinalBlock = command.Bytes.Length < Context.BlockSize;
                windowPacketsReceived++;

                //RFC 7440: ack once per negotiated window, or immediately on the
                //final (short) block regardless of how many packets are in the
                //current window. Context.WindowSize defaults to 1 when the sender
                //didn't negotiate windowing, which reduces this to the classic
                //ack-every-block behaviour.
                if (isFinalBlock || windowPacketsReceived >= Context.WindowSize)
                {
                    SendAcknowledgement(command.BlockNumber);
                    windowPacketsReceived = 0;
                }

                //Was that the last block of data?
                if (isFinalBlock)
                {
                    Context.RaiseOnFinished();
                    Context.SetState(new Closed());
                }
                else
                {
                    lastBlockNumber = command.BlockNumber;
                    nextBlockNumber = Context.BlockCounterWrapping.CalculateNextBlockNumber(command.BlockNumber);
                    bytesReceived += command.Bytes.Length;
                    Context.RaiseOnProgress(bytesReceived);
                }
            }
            else
            if (command.BlockNumber == lastBlockNumber)
            {
                //We received the previous block again -- the sender is retransmitting
                //after a lost ack or rolling its window back to a gap. Re-ack it
                //immediately and reset the window count so recovery doesn't have to
                //wait for a full window's worth of packets again.
                SendAcknowledgement(command.BlockNumber);
                windowPacketsReceived = 0;
            }
        }

        public override void OnCancel(TftpErrorPacket reason)
        {
            Context.SetState(new CancelledByUser(reason));
        }

        public override void OnError(Error command)
        {
            Context.SetState(new ReceivedError(command));
        }

        private void SendAcknowledgement(ushort blockNumber)
        {
            Acknowledgement ack = new Acknowledgement(blockNumber);
            Context.GetConnection().Send(ack);
            ResetTimeout();
        }
    }
}
