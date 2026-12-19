import { Service } from '@angular/core';
import { Allocation } from './allocation';

@Service()
export class AllocationParsingService {
    saveAs(blob: Blob, filename: string) {
        const url = window.URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = filename;
        a.click();
        window.URL.revokeObjectURL(url);
    }

    doAllocationParsing(emails: string[], allocation: Allocation | undefined) {
        console.log("allocation parsing started")
        const numEmails = emails.length; // Array of email strings
        const numParticipants = allocation?.numberOfParticipants;
        if (numEmails != numParticipants) {
            return `Email parsing failed. Expected ${numParticipants} participants, got ${numEmails}`;
        }
        const matching = allocation?.matching; // 3d array of numbers
        const result = matching?.map((round) =>
            round.map((group) =>
                group.map((element) => emails[element])
            )
        );
        return result;
    }
}
