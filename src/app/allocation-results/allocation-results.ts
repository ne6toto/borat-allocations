import { Component, input, ChangeDetectionStrategy, signal, output, inject } from '@angular/core';
import { Allocation } from '../allocation';
import { MatExpansionModule } from '@angular/material/expansion';
import { MatListModule } from '@angular/material/list';
import { NiceDisplayImpurePipe } from '../nice-display-impure.pipe';
import { MatButtonModule } from '@angular/material/button';
import { RouterLink, RouterOutlet } from '@angular/router';
import { MatCardModule } from '@angular/material/card';
import { AllocationParsingService } from '../allocation-parsing.service';


@Component({
  selector: 'app-allocation-results',
  imports: [MatExpansionModule, MatListModule, MatButtonModule, MatCardModule, NiceDisplayImpurePipe, RouterLink],
  templateUrl: './allocation-results.html',
  changeDetection: ChangeDetectionStrategy.Eager,
  providers: [NiceDisplayImpurePipe],
  styleUrl: './allocation-results.scss'
})
export class AllocationResults {

  allocationList = input.required<Allocation[]>();
  numberOfParticipants = input.required<number>();
  searchCleared = output<void>();
  allocationParsingService: AllocationParsingService = inject(AllocationParsingService);
  
  // Step functions control the accordion
  step = signal(-1);

  setStep(index: number) {
    this.step.set(index);
  }

  nextStep() {
    this.step.update(i => i + 1);
  }

  prevStep() {
    this.step.update(i => i - 1);
  }

  onClearSearch() {
    this.searchCleared.emit();
  }

  downloadAllocation(allocation: Allocation) {
    const blob = new Blob([JSON.stringify(allocation.matching)], {
      type: 'application/json',
    });
    this.allocationParsingService.saveAs(blob, `allocation${allocation.id}.txt`);
  }

  // saveAs(blob: Blob, filename: string) {
  //   const url = window.URL.createObjectURL(blob);
  //   const a = document.createElement('a');
  //   a.href = url;
  //   a.download = filename;
  //   a.click();
  //   window.URL.revokeObjectURL(url);
  // }

}
