using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.IO;
using Tftp.Net.Trace;

namespace Tftp.Net.Transfer.States
{
    class Sending : StateThatExpectsMessagesFromDefaultEndPoint
    {
        private class SentPacket
        {
            public ushort BlockNumber { get; set; }
            public byte[] Data { get; set; }
            public ITftpCommand Command { get; set; }
        }

        private readonly List<SentPacket> window = new List<SentPacket>();
        private ushort lastBlockNumber = 0;
        private long bytesAcknowledged = 0;
        private bool lastPacketWasSent = false;

        public override void OnStateEnter()
        {
            base.OnStateEnter();
            
            int windowSize = Context.NegotiatedOptions != null ? Context.NegotiatedOptions.WindowSize : 1;
            while (window.Count < windowSize && !lastPacketWasSent)
            {
                ushort nextBlock = (window.Count == 0) ? (ushort)1 : Context.BlockCounterWrapping.CalculateNextBlockNumber(lastBlockNumber);
                SendNextPacket(nextBlock);
            }
            ResetTimeout();
        }

        public override void OnAcknowledgement(Acknowledgement command)
        {
            int index = -1;
            for (int i = 0; i < window.Count; i++)
            {
                if (window[i].BlockNumber == command.BlockNumber)
                {
                    index = i;
                    break;
                }
            }

            if (index == -1)
                return;

            long newlyAcknowledged = 0;
            for (int i = 0; i <= index; i++)
            {
                newlyAcknowledged += window[i].Data.Length;
            }
            bytesAcknowledged += newlyAcknowledged;
            Context.RaiseOnProgress(bytesAcknowledged);

            window.RemoveRange(0, index + 1);

            if (lastPacketWasSent && window.Count == 0)
            {
                Context.RaiseOnFinished();
                Context.SetState(new Closed());
            }
            else
            {
                int windowSize = Context.NegotiatedOptions != null ? Context.NegotiatedOptions.WindowSize : 1;
                while (window.Count < windowSize && !lastPacketWasSent)
                {
                    ushort nextBlock = Context.BlockCounterWrapping.CalculateNextBlockNumber(lastBlockNumber);
                    SendNextPacket(nextBlock);
                }
                ResetTimeout();
            }
        }

        public override void OnError(Error command)
        {
            Context.SetState(new ReceivedError(command));
        }

        public override void OnCancel(TftpErrorPacket reason)
        {
            Context.SetState(new CancelledByUser(reason));
        }

        protected override void HandleTimeout()
        {
            TftpTrace.Trace("Windowed retransmission.", Context);
            foreach (var packet in window)
            {
                Context.GetConnection().Send(packet.Command);
            }
        }

        #region Helper Methods
        private void SendNextPacket(ushort blockNumber)
        {
            if (Context.InputOutputStream == null)
                return;

            byte[] data = new byte[Context.BlockSize];
            int packetLength = Context.InputOutputStream.Read(data, 0, data.Length);
            lastBlockNumber = blockNumber;

            if (packetLength != data.Length)
            {
                lastPacketWasSent = true;
                Array.Resize(ref data, packetLength);
            }

            ITftpCommand dataCommand = new Data(blockNumber, data);
            Context.GetConnection().Send(dataCommand);

            window.Add(new SentPacket { BlockNumber = blockNumber, Data = data, Command = dataCommand });
        }

        #endregion
    }
}
